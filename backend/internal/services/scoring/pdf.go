package scoring

import (
	"bytes"
	"context"
	"errors"
	"strings"

	pdf "github.com/giraffesyo/pdf"
)

// ExtractPDFText extracts text from text-based PDF documents.
// Scanned PDFs without a text layer require OCR.
func ExtractPDFText(data []byte) (string, error) {
	if !bytes.HasPrefix(data, []byte("%PDF-")) {
		return "", errors.New("invalid PDF header")
	}

	if len(data) == 0 {
		return "", errors.New("empty PDF file")
	}

	doc, err := pdf.Extract(
		context.Background(),
		bytes.NewReader(data),
		int64(len(data)),
	)
	if err != nil {
		return "", err
	}

	text := normalizeWhitespace(doc.Text())

	if strings.TrimSpace(text) == "" {
		return "", errors.New(
			"PDF contains no extractable text; OCR may be required",
		)
	}

	return text, nil
}
