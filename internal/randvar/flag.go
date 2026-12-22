// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package randvar

import (
	"encoding/binary"
	"flag"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
)

var randVarRE = regexp.MustCompile(`^(?:(latest|uniform|zipf):)?(\d+)(?:-(\d+))?$`)

// Flag provides a command line flag interface for specifying static random
// variables.
type Flag struct {
	Static
	spec string
}

// NewFlag creates a new Flag initialized with the specified spec. It panics if
// the spec is invalid; use Flag.Set for specs that come from the user.
func NewFlag(spec string) *Flag {
	f := &Flag{}
	if err := f.Set(spec); err != nil {
		panic(errors.NewAssertionErrorWithWrappedErrf(err, "invalid default spec %q", errors.Safe(spec)))
	}
	return f
}

// String implements [fmt.Stringer].
func (f *Flag) String() string {
	return f.spec
}

// Type implements the Flag.Value interface.
func (f *Flag) Type() string {
	return "randvar"
}

// Set implements the Flag.Value interface.
func (f *Flag) Set(spec string) error {
	m := randVarRE.FindStringSubmatch(spec)
	if m == nil {
		return errors.Errorf("invalid random var spec: %s", errors.Safe(spec))
	}

	minValue, err := strconv.Atoi(m[2])
	if err != nil {
		return errors.Wrapf(err, "invalid random var spec %q", errors.Safe(spec))
	}
	maxValue := minValue
	if m[3] != "" {
		maxValue, err = strconv.Atoi(m[3])
		if err != nil {
			return errors.Wrapf(err, "invalid random var spec %q", errors.Safe(spec))
		}
	}

	switch strings.ToLower(m[1]) {
	case "", "uniform":
		f.Static = NewUniform(uint64(minValue), uint64(maxValue))
	case "latest":
		f.Static, err = NewSkewedLatest(uint64(minValue), uint64(maxValue), 0.99)
		if err != nil {
			return err
		}
	case "zipf":
		var err error
		f.Static, err = NewZipf(uint64(minValue), uint64(maxValue), 0.99)
		if err != nil {
			return err
		}
	default:
		return errors.Errorf("unknown random var distribution: %s", errors.Safe(m[1]))
	}
	f.spec = spec
	return nil
}

// BytesFlag is a StaticBytes implementation that provides a command line flag
// interface. The specification provides for both the length of the random bytes
// and a target compression ratio.
type BytesFlag struct {
	sizeFlag          Flag
	targetCompression float64
	spec              string
}

var _ StaticBytes = (*BytesFlag)(nil)
var _ flag.Value = (*BytesFlag)(nil)

// NewBytesFlag creates a new BytesFlag initialized with the specified spec. It
// panics if the spec is invalid; use BytesFlag.Set for specs that come from the
// user.
func NewBytesFlag(spec string) *BytesFlag {
	f := &BytesFlag{}
	if err := f.Set(spec); err != nil {
		panic(errors.NewAssertionErrorWithWrappedErrf(err, "invalid default spec %q", errors.Safe(spec)))
	}
	return f
}

// String implements [fmt.Stringer].
func (f *BytesFlag) String() string {
	return f.spec
}

// Type implements the [flag.Value] interface.
func (f *BytesFlag) Type() string {
	return "randbytes"
}

// Set implements the [flag.Value] interface.
func (f *BytesFlag) Set(spec string) error {
	parts := strings.Split(spec, "/")
	if len(parts) == 0 || len(parts) > 2 {
		return errors.Errorf("invalid randbytes spec: %s", errors.Safe(spec))
	}
	if err := f.sizeFlag.Set(parts[0]); err != nil {
		return err
	}
	f.targetCompression = 1.0
	if len(parts) == 2 {
		var err error
		f.targetCompression, err = strconv.ParseFloat(parts[1], 64)
		if err != nil {
			return errors.Wrapf(err, "invalid randbytes spec %q", errors.Safe(spec))
		}
	}
	f.spec = spec
	return nil
}

// Bytes returns random bytes. The length of the random bytes comes from the
// internal sizeFlag.
func (f *BytesFlag) Bytes(r *rand.Rand, buf []byte) []byte {
	size := int(f.sizeFlag.Uint64(r))
	uniqueSize := max(int(float64(size)/f.targetCompression), 1)
	if cap(buf) < size {
		buf = make([]byte, size)
	}
	data := buf[:size]
	offset := 0
	for offset+8 <= uniqueSize {
		binary.LittleEndian.PutUint64(data[offset:], r.Uint64())
		offset += 8
	}
	word := r.Uint64()
	for offset < uniqueSize {
		data[offset] = byte(word)
		word >>= 8
		offset++
	}
	for offset < size {
		data[offset] = data[offset-uniqueSize]
		offset++
	}
	return data
}
