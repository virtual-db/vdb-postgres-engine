package engine

import (
	"strconv"
	"strings"

	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/korean"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
)

func itoa(n uint32) string { return strconv.FormatUint(uint64(n), 10) }

// encodings are PostgreSQL's client encodings besides UTF8, by its names.
var encodings = map[string]encoding.Encoding{
	"LATIN1": charmap.ISO8859_1, "LATIN2": charmap.ISO8859_2, "LATIN3": charmap.ISO8859_3, "LATIN4": charmap.ISO8859_4,
	"LATIN5": charmap.ISO8859_9, "LATIN6": charmap.ISO8859_10, "LATIN7": charmap.ISO8859_13, "LATIN8": charmap.ISO8859_14,
	"LATIN9": charmap.ISO8859_15, "LATIN10": charmap.ISO8859_16, "ISO_8859_5": charmap.ISO8859_5, "ISO_8859_6": charmap.ISO8859_6,
	"ISO_8859_7": charmap.ISO8859_7, "ISO_8859_8": charmap.ISO8859_8,
	"WIN866": charmap.CodePage866, "WIN874": charmap.Windows874, "WIN1250": charmap.Windows1250, "WIN1251": charmap.Windows1251,
	"WIN1252": charmap.Windows1252, "WIN1253": charmap.Windows1253, "WIN1254": charmap.Windows1254, "WIN1255": charmap.Windows1255,
	"WIN1256": charmap.Windows1256, "WIN1257": charmap.Windows1257, "WIN1258": charmap.Windows1258,
	"KOI8R": charmap.KOI8R, "KOI8U": charmap.KOI8U,
	"EUC_JP": japanese.EUCJP, "SJIS": japanese.ShiftJIS, "EUC_KR": korean.EUCKR, "UHC": korean.EUCKR,
	"EUC_CN": simplifiedchinese.GBK, "GBK": simplifiedchinese.GBK, "GB18030": simplifiedchinese.GB18030, "BIG5": traditionalchinese.Big5,
}

// text turns a client's text into the UTF-8 that plugins get, and back.
type text struct{ e encoding.Encoding }

func textOf(name *string) text {
	if name == nil {
		return text{}
	}
	return text{encodings[*name]}
}

// decode puts a replacement character for bytes that are not text in the
// client's encoding, or in one that is not listed: a plugin must see every
// statement, and PostgreSQL still gets the client's bytes if it changes nothing.
func (t text) decode(b []byte) string {
	if t.e != nil {
		if s, err := t.e.NewDecoder().Bytes(b); err == nil {
			b = s
		}
	}
	return strings.ToValidUTF8(string(b), "\uFFFD")
}

// encode puts ? for what the client's encoding does not have.
func (t text) encode(s string) []byte {
	if t.e == nil {
		return []byte(s)
	}
	var out []byte
	for _, r := range s {
		b, err := t.e.NewEncoder().Bytes([]byte(string(r)))
		if err != nil {
			b = []byte{'?'}
		}
		out = append(out, b...)
	}
	return out
}
