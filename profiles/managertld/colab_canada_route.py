"""Bind native RX Colab network sockets to the existing Canada VPN.

Loaded only by the Colab entrypoint, before provider imports. Native OAuth,
HOME, keyring, arguments and local callbacks are unchanged. No privileged
helper or additional tunnel is required on RX's Linux kernel.
"""
import errno
import ipaddress
import socket

_INTERFACE = b"wg-canada\0"
_NativeSocket = socket.socket


class CanadaSocket(_NativeSocket):
    def _route(self, address):
        if self.family not in (socket.AF_INET, socket.AF_INET6):
            return
        host = address[0]
        if isinstance(host, bytes):
            host = host.decode('ascii')
        if host.lower().rstrip('.') == 'localhost':
            return
        try:
            ip = ipaddress.ip_address(host.split('%', 1)[0])
            if ip.is_loopback or (getattr(ip, 'ipv4_mapped', None) and ip.ipv4_mapped.is_loopback):
                return
        except ValueError:
            pass
        if self.family == socket.AF_INET6:
            raise OSError(errno.ENETUNREACH, 'Canada VPN has no IPv6 route')
        # Binding failure is propagated; never retry on the ordinary default.
        self.setsockopt(socket.SOL_SOCKET, socket.SO_BINDTODEVICE, _INTERFACE)

    def connect(self, address):
        self._route(address)
        return super().connect(address)

    def connect_ex(self, address):
        try:
            self._route(address)
        except OSError as exc:
            return exc.errno or errno.ENETUNREACH
        return super().connect_ex(address)

    def sendto(self, data, *args):
        if args:
            self._route(args[-1])
        return super().sendto(data, *args)

    def sendmsg(self, buffers, ancdata=(), flags=0, address=None):
        if address is not None:
            self._route(address)
        return super().sendmsg(buffers, ancdata, flags, address)


def activate():
    socket.socket = CanadaSocket
