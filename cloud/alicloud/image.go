package alicloud

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"log"
	"maps"
	"slices"
	"strconv"
	"time"

	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

/**
 * BuildImage 开一台带公网的临时 spot 跑 setup, 打成自定义镜像, 最后释放临时机。
 */
func (p *Provider) BuildImage(ctx context.Context, spec cloud.ImageBuildSpec, progress func(stage string)) (string, error) {
	net, err := p.network(ctx, spec.Region)
	if err != nil {
		return "", err
	}
	client, err := p.ecs(spec.Region)
	if err != nil {
		return "", err
	}

	baseResp, err := client.DescribeImageFromFamilyWithContext(ctx, &ecs.DescribeImageFromFamilyRequest{
		RegionId:    dara.String(spec.Region),
		ImageFamily: dara.String(p.cfg.BaseImageFamily),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: DescribeImageFromFamily %s: %w", p.cfg.BaseImageFamily, err)
	}
	if baseResp.Body.Image == nil || dara.StringValue(baseResp.Body.Image.ImageId) == "" {
		return "", fmt.Errorf("alicloud: image family %s has no image in %s", p.cfg.BaseImageFamily, spec.Region)
	}
	baseImage := dara.StringValue(baseResp.Body.Image.ImageId)

	// 临时机用一小时保护期的 spot, 做镜像期间不会被回收
	zone := ""
	category := ""
	stocked, err := p.stockedTypes(ctx, client, spec.Region, 1)
	if err != nil {
		return "", err
	}
	for _, z := range slices.Sorted(maps.Keys(net.vswitches)) {
		if stocked[z][p.cfg.BuilderInstanceType] != cloud.StockWithStock {
			continue
		}

		c, found, err := p.diskCategory(ctx, client, spec.Region, z, p.cfg.BuilderInstanceType, true)
		if err != nil {
			return "", err
		}
		if found {
			zone = z
			category = c
			break
		}
	}
	if zone == "" {
		return "", fmt.Errorf("alicloud: no zone in %s has %s in stock with a supported system disk for the image builder", spec.Region, p.cfg.BuilderInstanceType)
	}

	req := &ecs.RunInstancesRequest{
		RegionId:                 dara.String(spec.Region),
		ZoneId:                   dara.String(zone),
		InstanceType:             dara.String(p.cfg.BuilderInstanceType),
		ImageId:                  dara.String(baseImage),
		SecurityGroupId:          dara.String(net.securityGroupID),
		VSwitchId:                dara.String(net.vswitches[zone]),
		InstanceChargeType:       dara.String("PostPaid"),
		SpotStrategy:             dara.String("SpotAsPriceGo"),
		SpotDuration:             dara.Int32(1),
		SpotInterruptionBehavior: dara.String("Terminate"),
		InternetChargeType:       dara.String("PayByTraffic"),
		InternetMaxBandwidthOut:  dara.Int32(100),
		// 万一没删掉, 两小时后自己释放
		AutoReleaseTime: dara.String(time.Now().UTC().Add(2 * time.Hour).Format("2006-01-02T15:04:05Z")),
		SystemDisk: &ecs.RunInstancesRequestSystemDisk{
			Category: dara.String(category),
			Size:     dara.String(strconv.Itoa(p.cfg.SystemDisk.SizeGiB)),
		},
		InstanceName: dara.String("gleaner-image-builder"),
		Amount:       dara.Int32(1),
		ClientToken:  dara.String(rand.Text()),
		Tag: []*ecs.RunInstancesRequestTag{
			{Key: dara.String("gleaner-image-builder"), Value: dara.String(spec.Name)},
		},
	}

	builder, err := p.runInstance(ctx, spec.Region, req)
	if err != nil {
		return "", err
	}
	progress(fmt.Sprintf("Builder %s (%s) launched in %s from %s.", builder, p.cfg.BuilderInstanceType, zone, baseImage))

	defer func() {
		// 用独立的 context, 调用方取消了也要把临时机删掉
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		err := poll(cleanupCtx, 15*time.Second, 5*time.Minute, func() (bool, error) {
			err := p.deleteInstance(cleanupCtx, spec.Region, builder)
			if err != nil {
				log.Printf("[Warning] alicloud: release image builder %s: %v", builder, err)
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			log.Printf("[Error] alicloud: image builder %s was not released, it releases itself in two hours: %v", builder, err)
		}
	}()

	err = p.waitCloudAssistant(ctx, client, spec.Region, builder)
	if err != nil {
		return "", err
	}

	progress("Running the setup script.")
	output, err := p.runScript(ctx, client, spec.Region, builder, spec.Setup)
	if err != nil {
		return "", err
	}
	log.Printf("[Info] alicloud: setup on %s finished: %s", builder, tail(output, 500))

	// 快照不等页缓存落盘, 不 sync 的话刚写的文件在镜像里是空的
	_, err = p.runScript(ctx, client, spec.Region, builder, "sync")
	if err != nil {
		return "", err
	}

	var tags []*ecs.CreateImageRequestTag
	for _, k := range slices.Sorted(maps.Keys(spec.Tags)) {
		tags = append(tags, &ecs.CreateImageRequestTag{Key: dara.String(k), Value: dara.String(spec.Tags[k])})
	}

	imageResp, err := client.CreateImageWithContext(ctx, &ecs.CreateImageRequest{
		RegionId:   dara.String(spec.Region),
		InstanceId: dara.String(builder),
		ImageName:  dara.String(spec.Name),
		Tag:        tags,
	}, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: CreateImage: %w", err)
	}
	imageID := dara.StringValue(imageResp.Body.ImageId)
	progress(fmt.Sprintf("Creating image %s.", imageID))

	lastProgress := ""
	err = poll(ctx, 10*time.Second, 30*time.Minute, func() (bool, error) {
		resp, err := client.DescribeImagesWithContext(ctx, &ecs.DescribeImagesRequest{
			RegionId: dara.String(spec.Region),
			ImageId:  dara.String(imageID),
			Status:   dara.String("Creating,Available,CreateFailed,UnAvailable"),
		}, &dara.RuntimeOptions{})
		if err != nil {
			return false, fmt.Errorf("alicloud: DescribeImages %s: %w", imageID, err)
		}
		if resp.Body.Images == nil || len(resp.Body.Images.Image) == 0 {
			return false, nil
		}

		img := resp.Body.Images.Image[0]
		status := dara.StringValue(img.Status)
		switch status {
		case "Available":
			return true, nil
		case "CreateFailed", "UnAvailable":
			return false, fmt.Errorf("alicloud: image %s is %s", imageID, status)
		}

		pct := dara.StringValue(img.Progress)
		if pct != lastProgress {
			lastProgress = pct
			progress(fmt.Sprintf("Image %s at %s.", imageID, pct))
		}
		return false, nil
	})
	if err != nil {
		return "", err
	}
	return imageID, nil
}

/**
 * DeleteImage 删掉一个自定义镜像和它的快照: 云上删镜像不会删快照, 留着按容量一直计费。
 */
func (p *Provider) DeleteImage(ctx context.Context, region, imageID string) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	// 镜像删了就查不到它的快照了, 先记下来
	resp, err := client.DescribeImagesWithContext(ctx, &ecs.DescribeImagesRequest{
		RegionId: dara.String(region),
		ImageId:  dara.String(imageID),
		Status:   dara.String("Creating,Available,CreateFailed,UnAvailable"),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: DescribeImages %s: %w", imageID, err)
	}
	var snapshots []string
	if resp.Body.Images != nil {
		for _, img := range resp.Body.Images.Image {
			if img.DiskDeviceMappings == nil {
				continue
			}
			for _, disk := range img.DiskDeviceMappings.DiskDeviceMapping {
				if dara.StringValue(disk.SnapshotId) != "" {
					snapshots = append(snapshots, dara.StringValue(disk.SnapshotId))
				}
			}
		}
	}

	_, err = client.DeleteImageWithContext(ctx, &ecs.DeleteImageRequest{
		RegionId: dara.String(region),
		ImageId:  dara.String(imageID),
	}, &dara.RuntimeOptions{})
	if err != nil && errorCode(err) != "InvalidImageId.NotFound" {
		return fmt.Errorf("alicloud: DeleteImage %s: %w", imageID, err)
	}

	for _, id := range snapshots {
		// 镜像刚删时快照可能还标着被它用, 等一会儿再删
		var last error
		err = poll(ctx, 5*time.Second, 2*time.Minute, func() (bool, error) {
			_, last = client.DeleteSnapshotWithContext(ctx, &ecs.DeleteSnapshotRequest{
				SnapshotId: dara.String(id),
			}, &dara.RuntimeOptions{})
			return last == nil || errorCode(last) == "InvalidSnapshotId.NotFound", nil
		})
		if err != nil {
			return fmt.Errorf("alicloud: DeleteSnapshot %s of image %s: %w (last error: %v)", id, imageID, err, last)
		}
	}
	return nil
}

/**
 * waitCloudAssistant 等实例跑起来、云助手上线。
 */
func (p *Provider) waitCloudAssistant(ctx context.Context, client *ecs.Client, region, id string) error {
	err := poll(ctx, 5*time.Second, 5*time.Minute, func() (bool, error) {
		resp, err := client.DescribeCloudAssistantStatusWithContext(ctx, &ecs.DescribeCloudAssistantStatusRequest{
			RegionId:   dara.String(region),
			InstanceId: dara.StringSlice([]string{id}),
		}, &dara.RuntimeOptions{})
		if err != nil {
			return false, fmt.Errorf("alicloud: DescribeCloudAssistantStatus %s: %w", id, err)
		}

		set := resp.Body.InstanceCloudAssistantStatusSet
		if set == nil || len(set.InstanceCloudAssistantStatus) == 0 {
			return false, nil
		}
		return dara.StringValue(set.InstanceCloudAssistantStatus[0].CloudAssistantStatus) == "true", nil
	})
	if err != nil {
		return fmt.Errorf("alicloud: cloud assistant on %s: %w", id, err)
	}
	return nil
}

/**
 * runScript 用云助手以 root 跑一段 shell, 返回输出; 退出码非 0 时 error 带上输出尾部。
 */
func (p *Provider) runScript(ctx context.Context, client *ecs.Client, region, id, script string) (string, error) {
	return p.runCommand(ctx, client, region, id, "RunShellScript", script)
}

/**
 * runCommand 用云助手跑一段 RunShellScript / RunPowerShellScript, 等它结束。
 */
func (p *Provider) runCommand(ctx context.Context, client *ecs.Client, region, id, commandType, script string) (string, error) {
	resp, err := client.RunCommandWithContext(ctx, &ecs.RunCommandRequest{
		RegionId:        dara.String(region),
		InstanceId:      dara.StringSlice([]string{id}),
		Type:            dara.String(commandType),
		CommandContent:  dara.String(base64.StdEncoding.EncodeToString([]byte(script))),
		ContentEncoding: dara.String("Base64"),
		Timeout:         dara.Int64(3600),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: RunCommand on %s: %w", id, err)
	}
	invokeID := dara.StringValue(resp.Body.InvokeId)

	var result *ecs.DescribeInvocationResultsResponseBodyInvocationInvocationResultsInvocationResult
	err = poll(ctx, 5*time.Second, 65*time.Minute, func() (bool, error) {
		resp, err := client.DescribeInvocationResultsWithContext(ctx, &ecs.DescribeInvocationResultsRequest{
			RegionId:        dara.String(region),
			InvokeId:        dara.String(invokeID),
			ContentEncoding: dara.String("PlainText"),
		}, &dara.RuntimeOptions{})
		if err != nil {
			return false, fmt.Errorf("alicloud: DescribeInvocationResults %s: %w", invokeID, err)
		}

		inv := resp.Body.Invocation
		if inv == nil || inv.InvocationResults == nil || len(inv.InvocationResults.InvocationResult) == 0 {
			return false, nil
		}

		r := inv.InvocationResults.InvocationResult[0]
		switch dara.StringValue(r.InvocationStatus) {
		case "Success", "Failed", "Error", "Timeout", "Cancelled", "Terminated":
			result = r
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		return "", err
	}

	output := dara.StringValue(result.Output)
	if dara.StringValue(result.InvocationStatus) != "Success" || dara.Int64Value(result.ExitCode) != 0 {
		return output, fmt.Errorf("alicloud: setup on %s ended %s with exit code %d (%s): %s",
			id, dara.StringValue(result.InvocationStatus), dara.Int64Value(result.ExitCode), dara.StringValue(result.ErrorInfo), tail(output, 2000))
	}
	return output, nil
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n:]
}

var _ cloud.ImageBuilder = (*Provider)(nil)
var _ cloud.NetworkProvisioner = (*Provider)(nil)
