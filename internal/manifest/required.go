package manifest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"unicode/utf8"
)

type Required struct {
	Files        []string
	Dirs         []string
	CompleteDirs []string
}

func LoadRequired(filename string) (Required, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return Required{}, err
	}
	if !json.Valid(data) || !utf8.Valid(data) || !validUnicodeEscapes(data) {
		return Required{}, fmt.Errorf("%s: invalid UTF-8 JSON", filename)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	start, _ := dec.Token()
	if start != json.Delim('{') {
		return Required{}, fmt.Errorf("%s: expected a required-path object", filename)
	}
	var r Required
	fields := map[string]*[]string{"files": &r.Files, "dirs": &r.Dirs, "complete_dirs": &r.CompleteDirs}
	for dec.More() {
		key, _ := dec.Token()
		name := key.(string)
		dest, ok := fields[name]
		if !ok {
			return Required{}, fmt.Errorf("%s: unknown or repeated field %q", filename, name)
		}
		if err := dec.Decode(dest); err != nil || *dest == nil {
			return Required{}, fmt.Errorf("%s: %s must be an array of paths", filename, name)
		}
		delete(fields, name)
	}
	return r, nil
}

func validUnicodeEscapes(data []byte) bool {
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			continue
		}
		i++
		if data[i] != 'u' {
			continue
		}
		value, _ := strconv.ParseUint(string(data[i+1:i+5]), 16, 16)
		i += 4
		if value < 0xd800 || value > 0xdfff {
			continue
		}
		if value > 0xdbff || i+7 > len(data) || string(data[i+1:i+3]) != `\u` {
			return false
		}
		low, _ := strconv.ParseUint(string(data[i+3:i+7]), 16, 16)
		if low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}
