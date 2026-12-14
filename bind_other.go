//go:build !darwin

package main

import (
	"errors"
	"net"
)

func bindInterface(_ *net.Dialer, _ string) error {
	return errors.New("-interface requires macOS")
}
