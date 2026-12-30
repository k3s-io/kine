package nats

import (
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/klauspost/compress/s2"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/shengdoushi/base58"
)

const (
	noRootPrefix              = "meta"
	valueDecoderAllocBlock    = 1024
	valueDecoderPoolMaxRetain = 65536
)

var keyAlphabet = base58.BitcoinAlphabet

var valueDecoderPool = sync.Pool{
	New: func() any {
		return s2.NewReader(nil, s2.ReaderAllocBlock(valueDecoderAllocBlock))
	},
}

// keyCodec turns keys like /this/is/a.test.key into Base58 encoded values
// split on `.` This is because NATS keys are split on . rather than /.
type keyCodec struct{}

func (e *keyCodec) EncodeRange(prefix string) (string, error) {
	if prefix == "/" {
		return ">", nil
	}

	if prefix == noRootPrefix {
		return fmt.Sprintf("%s.>", noRootPrefix), nil
	}

	ek, err := e.Encode(strings.TrimSuffix(prefix, "/"))
	if err != nil {
		return "", err
	}

	return ek + ".>", nil
}

func (*keyCodec) Encode(key string) (string, error) {
	if key == "" || key == "/" {
		return "", jetstream.ErrInvalidKey
	}

	hasRootPrefix := strings.HasPrefix(key, "/")

	// Trim leading slashes
	key = strings.TrimPrefix(key, "/")

	var enc strings.Builder
	// Base58 makes each part at most 138% as long.
	enc.Grow(len(noRootPrefix) + len(key)*138/100 + strings.Count(key, "/") + 2)

	// Differentiate between key foo and /foo
	// foo -> meta.base58(foo)
	// /foo -> base58(foo)
	if !hasRootPrefix {
		enc.WriteString(noRootPrefix)
	}

	for part := range strings.SplitSeq(key, "/") {
		if part == "" {
			part = "/"
		}

		if enc.Len() > 0 {
			enc.WriteByte('.')
		}
		enc.WriteString(base58.Encode([]byte(part), keyAlphabet))
	}

	return enc.String(), nil
}

func (*keyCodec) Decode(key string) (keyString, error) {
	hasRootPrefix := !strings.HasPrefix(key, noRootPrefix)

	var dk strings.Builder
	// Base58 makes each part at least 138% as long, so this is enough.
	dk.Grow(len(key))

	parts := 0
	for s := range strings.SplitSeq(key, ".") {
		// Skip meta prefix. It represents the absence
		// of a leading '/'
		if s == noRootPrefix {
			continue
		}

		decodedPart, err := base58.Decode(s, keyAlphabet)
		if err != nil {
			return "", err
		}

		if parts > 0 || hasRootPrefix {
			dk.WriteByte('/')
		}
		parts++

		if string(decodedPart) != "/" {
			dk.Write(decodedPart)
		}
	}

	if parts == 0 {
		return "", jetstream.ErrInvalidKey
	}

	return keyString(dk.String()), nil
}

type keyString string

func (k keyString) InRange(key, end string) bool {
	return key == "" || (end != "" && string(k) >= key && string(k) < end) || string(k) == key
}

// valueCodec is a codec that compresses values using s2.
type valueCodec struct{}

func (*valueCodec) Encode(src []byte, dst io.Writer) error {
	enc := s2.NewWriter(dst)
	err := enc.EncodeBuffer(src)
	if err != nil {
		enc.Close()
		return err
	}
	return enc.Close()
}

func (*valueCodec) Decode(src io.Reader, dst io.Writer) error {
	pooled := valueDecoderPool.Get()
	dec, ok := pooled.(*s2.Reader)
	if !ok {
		return fmt.Errorf("unexpected value decoder type %T", pooled)
	}
	dec.Reset(src)

	written, err := io.Copy(dst, dec)

	dec.Reset(nil)
	if err == nil &&
		written <= valueDecoderPoolMaxRetain &&
		dec.GetBufferCapacity() <= valueDecoderPoolMaxRetain {
		valueDecoderPool.Put(dec)
	}

	return err
}
