package platform

import (
	"net"
	"syscall"
)

func BindInterface(d *net.Dialer, name string) error {
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return err
	}
	d.Control = func(_, _ string, raw syscall.RawConn) error {
		var e error
		if err := raw.Control(func(fd uintptr) {
			e = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IP, syscall.IP_BOUND_IF, iface.Index)
		}); err != nil {
			return err
		}
		return e
	}
	return nil
}
