package proxy

import (
	"encoding/binary"
	"fmt"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// convertArgs normalizes COM_STMT_EXECUTE parameters to plain Go values that
// can be both rendered as SQL literals and forwarded to the backend.
func convertArgs(args []any) ([]any, error) {
	out := make([]any, len(args))
	for i, a := range args {
		switch v := a.(type) {
		case nil, string, int64, uint64, float64:
			out[i] = v
		case int8:
			out[i] = int64(v)
		case int16:
			out[i] = int64(v)
		case int32:
			out[i] = int64(v)
		case int:
			out[i] = int64(v)
		case uint8:
			out[i] = uint64(v)
		case uint16:
			out[i] = uint64(v)
		case uint32:
			out[i] = uint64(v)
		case float32:
			out[i] = float64(v)
		case []byte:
			out[i] = string(v)
		case mysql.TypedBytes:
			s, err := typedBytes(v)
			if err != nil {
				return nil, err
			}
			out[i] = s
		default:
			return nil, fmt.Errorf("unsupported parameter type %T", a)
		}
	}
	return out, nil
}

func typedBytes(v mysql.TypedBytes) (string, error) {
	b := v.Bytes
	switch v.Type {
	case mysql.MYSQL_TYPE_DATE, mysql.MYSQL_TYPE_NEWDATE, mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_TIMESTAMP:
		switch len(b) {
		case 0:
			return "0000-00-00 00:00:00", nil
		case 4, 7, 11:
		default:
			return "", fmt.Errorf("malformed binary date parameter")
		}
		y, m, d := binary.LittleEndian.Uint16(b[0:2]), b[2], b[3]
		if len(b) == 4 {
			return fmt.Sprintf("%04d-%02d-%02d", y, m, d), nil
		}
		s := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", y, m, d, b[4], b[5], b[6])
		if len(b) == 11 {
			s += fmt.Sprintf(".%06d", binary.LittleEndian.Uint32(b[7:11]))
		}
		return s, nil
	case mysql.MYSQL_TYPE_TIME:
		switch len(b) {
		case 0:
			return "00:00:00", nil
		case 8, 12:
		default:
			return "", fmt.Errorf("malformed binary time parameter")
		}
		sign := ""
		if b[0] == 1 {
			sign = "-"
		}
		h := binary.LittleEndian.Uint32(b[1:5])*24 + uint32(b[5])
		s := fmt.Sprintf("%s%02d:%02d:%02d", sign, h, b[6], b[7])
		if len(b) == 12 {
			s += fmt.Sprintf(".%06d", binary.LittleEndian.Uint32(b[8:12]))
		}
		return s, nil
	}
	return string(b), nil
}
