package scoring

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

// ExtractCVText extracts text from TXT and DOCX files. PDF extraction is exposed
// through ExtractPDFText, which handles common text-based PDFs; scanned PDFs need OCR.

func ExtractCVText(filename string, data []byte) (string, error) {
	var text string

	switch strings.ToLower(filepath.Ext(filename)) {
	case ".txt":
		if !utf8Text(data) {
			return "", errors.New("CV text is not valid UTF-8")
		}
		text = normalizeWhitespace(string(data))

	case ".docx":
		var err error
		text, err = extractDOCXText(data)
		if err != nil {
			return "", err
		}

	case ".pdf":
		var err error
		text, err = ExtractPDFText(data)
		if err != nil {
			return "", err
		}

	default:
		return "", fmt.Errorf(
			"unsupported CV type %q: expected PDF, DOCX or TXT",
			filepath.Ext(filename),
		)
	}

	if strings.TrimSpace(text) == "" {
		return "", errors.New("CV contains no extractable text")
	}

	return normalizeWhitespace(text), nil
}

func utf8Text(data []byte) bool { return utf8.Valid(data) }

func extractDOCXText(data []byte) (string, error) {
	reader, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return "", fmt.Errorf("open DOCX: %w", err)
	}
	for _, file := range reader.File {
		if file.Name != "word/document.xml" {
			continue
		}
		rc, err := file.Open()
		if err != nil {
			return "", err
		}
		defer rc.Close()
		decoder := xml.NewDecoder(rc)
		var b strings.Builder
		for {
			token, err := decoder.Token()
			if err == io.EOF {
				break
			}
			if err != nil {
				return "", fmt.Errorf("read DOCX XML: %w", err)
			}
			switch t := token.(type) {
			case xml.StartElement:
				if t.Name.Local == "tab" {
					b.WriteByte(' ')
				}
				if t.Name.Local == "br" || t.Name.Local == "p" {
					b.WriteByte(' ')
				}
			case xml.CharData:
				b.Write([]byte(t))
			}
		}
		return normalizeWhitespace(b.String()), nil
	}
	return "", errors.New("DOCX does not contain word/document.xml")
}
