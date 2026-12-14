//go:build !darwin

package platform

import (
	"errors"
	"net"
)

func BindInterface(_ *net.Dialer, _ string) error {
	return errors.New("-interface requires macOS")
}
