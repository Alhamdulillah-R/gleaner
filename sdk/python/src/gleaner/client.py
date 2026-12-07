import hashlib
import json as jsonlib
import socket
import ssl
import uuid
from urllib.parse import urlencode, urlsplit

import grpc

from gleaner.v1 import gateway_pb2, gateway_pb2_grpc

# gateway 证书的 SAN 里写的名字, 按 IP 连时用它校验主机名
gateway_name = "gleaner-gateway"

# 一次请求和响应的上限, 和 gateway 一致
max_message_bytes = 64 << 20


class GleanerError(Exception):
    """
    gateway 没能把请求交给 worker, 或者 worker 没有给出响应
    """

    def __init__(self, code: grpc.StatusCode, message: str):
        super().__init__(f"{code.name}: {message}")
        self.code = code
        self.message = message


class Busy(GleanerError):
    """
    等到超时也没有空 slot, 请求没有发给任何 worker
    """


class WorkerLost(GleanerError):
    """
    affinity 绑定的 worker 已经不在了, 这一轮要从头再来
    """


class Unavailable(GleanerError):
    """
    gateway 连不上, 没有 ready 的 worker, 或者 worker 在转发途中断了
    """


class Timeout(GleanerError):
    """
    timeout 内没有拿到响应, 请求可能已经被 worker 处理
    """


class HTTPError(Exception):
    """
    raise_for_status 遇到 4xx 或 5xx
    """

    def __init__(self, response: "Response"):
        super().__init__(f"{response.status_code} for {response.method} {response.path}")
        self.response = response


class Headers(dict):
    """
    不区分大小写的响应头, 同名多个值用逗号连起来
    """

    def __init__(self, pairs):
        super().__init__()
        for name, value in pairs:
            key = name.lower()
            if key in self:
                dict.__setitem__(self, key, self[key] + ", " + value)
            else:
                dict.__setitem__(self, key, value)

    def __getitem__(self, name):
        return dict.__getitem__(self, name.lower())

    def __contains__(self, name):
        return dict.__contains__(self, name.lower())

    def get(self, name, default=None):
        return dict.get(self, name.lower(), default)


class Response:
    """
    worker 给的 HTTP 响应, 用法和 requests.Response 一样
    """

    def __init__(self, method: str, path: str, reply: gateway_pb2.CallResponse):
        self.method = method
        self.path = path
        self.status_code = reply.status
        self.headers = Headers((h.name, h.value) for h in reply.headers)
        self.content = reply.body
        # 接这个请求的 worker
        self.instance_id = reply.instance_id

    @property
    def ok(self) -> bool:
        return self.status_code < 400

    @property
    def encoding(self) -> str:
        content_type = self.headers.get("content-type", "")
        for part in content_type.split(";"):
            name, _, value = part.strip().partition("=")
            if name.lower() == "charset" and value:
                return value.strip('"')
        return "utf-8"

    @property
    def text(self) -> str:
        return self.content.decode(self.encoding, errors="replace")

    def json(self, **kwargs):
        return jsonlib.loads(self.content, **kwargs)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise HTTPError(self)

    def __repr__(self):
        return f"<Response [{self.status_code}]>"


class Session:
    """
    通过 gateway 调一个服务, 用法和 requests.Session 一样; 线程安全, 一个进程开一个就够
    """

    def __init__(self, gateway: str, workload: str, token: str, cert_sha256: str, timeout: float = 120):
        self.gateway = gateway
        self.workload = workload
        self.timeout = timeout
        self.metadata = (("authorization", f"Bearer {token}"),)

        root = self.fetch_certificate(gateway, cert_sha256)
        self.channel = grpc.secure_channel(
            gateway,
            grpc.ssl_channel_credentials(root_certificates=root),
            options=[
                ("grpc.ssl_target_name_override", gateway_name),
                ("grpc.max_send_message_length", max_message_bytes),
                ("grpc.max_receive_message_length", max_message_bytes),
                # 有状态的服务不能收两次, 连 gRPC 自己的透明重试也关掉
                ("grpc.enable_retries", 0),
                ("grpc.keepalive_time_ms", 30000),
            ],
            compression=grpc.Compression.Gzip,
        )
        self.stub = gateway_pb2_grpc.GatewayStub(self.channel)

    def fetch_certificate(self, gateway: str, cert_sha256: str) -> bytes:
        """
        取 gateway 的证书并核对指纹, 返回 PEM 当信任根
        """
        host, _, port = gateway.rpartition(":")
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE

        with socket.create_connection((host.strip("[]"), int(port)), timeout=10) as sock:
            with context.wrap_socket(sock) as tls:
                der = tls.getpeercert(binary_form=True)

        got = hashlib.sha256(der).hexdigest()
        if got != cert_sha256.lower():
            raise ssl.SSLError(f"gateway {gateway} certificate {got} does not match the pinned {cert_sha256}")
        return ssl.DER_cert_to_PEM_cert(der).encode()

    def request(
        self,
        method: str,
        path: str,
        params=None,
        data=None,
        json=None,
        headers=None,
        timeout: float | None = None,
        affinity: str = "",
    ) -> Response:
        """
        发一个请求, 只发一次: 失败时抛 GleanerError, 由调用方决定要不要整轮重来
        """
        parts = urlsplit(path)
        target = parts.path or "/"
        query = parts.query
        if params:
            extra = urlencode(params, doseq=True)
            query = f"{query}&{extra}" if query else extra
        if query:
            target = f"{target}?{query}"

        header_list = list((headers or {}).items())
        body = b""
        if json is not None:
            body = jsonlib.dumps(json).encode()
            if not any(name.lower() == "content-type" for name, _ in header_list):
                header_list.append(("Content-Type", "application/json"))
        elif isinstance(data, str):
            body = data.encode()
        elif isinstance(data, dict):
            body = urlencode(data, doseq=True).encode()
            if not any(name.lower() == "content-type" for name, _ in header_list):
                header_list.append(("Content-Type", "application/x-www-form-urlencoded"))
        elif data is not None:
            body = bytes(data)

        call = gateway_pb2.CallRequest(
            workload=self.workload,
            method=method.upper(),
            path=target,
            headers=[gateway_pb2.Header(name=name, value=str(value)) for name, value in header_list],
            body=body,
            affinity=affinity,
        )

        try:
            reply = self.stub.Call(call, timeout=timeout or self.timeout, metadata=self.metadata)
        except grpc.RpcError as e:
            raise self.error(e) from e
        return Response(call.method, target, reply)

    def get(self, path: str, **kwargs) -> Response:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, **kwargs) -> Response:
        return self.request("POST", path, **kwargs)

    def put(self, path: str, **kwargs) -> Response:
        return self.request("PUT", path, **kwargs)

    def patch(self, path: str, **kwargs) -> Response:
        return self.request("PATCH", path, **kwargs)

    def delete(self, path: str, **kwargs) -> Response:
        return self.request("DELETE", path, **kwargs)

    def head(self, path: str, **kwargs) -> Response:
        return self.request("HEAD", path, **kwargs)

    def sticky(self, key: str | None = None) -> "Sticky":
        """
        开一个落在同一台 worker 上的会话, 多步有状态的协议用它
        """
        return Sticky(self, key or uuid.uuid4().hex)

    def release(self, affinity: str):
        """
        放掉一个 affinity 占的 slot
        """
        try:
            self.stub.Release(
                gateway_pb2.ReleaseRequest(workload=self.workload, affinity=affinity),
                timeout=10,
                metadata=self.metadata,
            )
        except grpc.RpcError as e:
            raise self.error(e) from e

    def error(self, e: grpc.RpcError) -> GleanerError:
        """
        把 gRPC 状态码换成 SDK 的异常
        """
        code = e.code()
        kinds = {
            grpc.StatusCode.RESOURCE_EXHAUSTED: Busy,
            grpc.StatusCode.FAILED_PRECONDITION: WorkerLost,
            grpc.StatusCode.UNAVAILABLE: Unavailable,
            grpc.StatusCode.DEADLINE_EXCEEDED: Timeout,
        }
        return kinds.get(code, GleanerError)(code, e.details() or "")

    def close(self):
        self.channel.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class Sticky:
    """
    同一个 affinity 的请求都落到同一台 worker, 用完 close 放掉 slot
    """

    def __init__(self, session: Session, key: str):
        self.session = session
        self.key = key

    def request(self, method: str, path: str, **kwargs) -> Response:
        return self.session.request(method, path, affinity=self.key, **kwargs)

    def get(self, path: str, **kwargs) -> Response:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, **kwargs) -> Response:
        return self.request("POST", path, **kwargs)

    def put(self, path: str, **kwargs) -> Response:
        return self.request("PUT", path, **kwargs)

    def patch(self, path: str, **kwargs) -> Response:
        return self.request("PATCH", path, **kwargs)

    def delete(self, path: str, **kwargs) -> Response:
        return self.request("DELETE", path, **kwargs)

    def close(self):
        self.session.release(self.key)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
