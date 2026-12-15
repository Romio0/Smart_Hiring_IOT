
package cv

import (
	"archive/zip"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ledongthuc/pdf"
)
const maxFileSize = 10 * 1024 * 1024 


func ExtractText(filePath string) (string, error) {

	// 1. Check if file exists
	info, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("cannot access CV file: %w", err)
	}

	// 2. Check file size
	if info.Size() > maxFileSize {
		return "", errors.New("CV file exceeds 10 MB limit")
	}

	if info.Size() == 0 {
		return "", errors.New("CV file is empty")
	}

	// 3. Detect file extension
	ext := strings.ToLower(filepath.Ext(filePath))

	var text string

	// 4. Extract according to file type
	switch ext {

	case ".txt":
		text, err = extractTXT(filePath)

	case ".pdf":
		text, err = extractPDF(filePath)

	case ".docx":
		text, err = extractDOCX(filePath)

	default:
		return "", fmt.Errorf("unsupported CV file type: %s", ext)
	}

	if err != nil {
		return "", fmt.Errorf("failed to extract CV text: %w", err)
	}

	// 5. Validate extracted text
	text = strings.TrimSpace(text)

	if text == "" {
		return "", errors.New("no readable text found in CV")
	}

	return text, nil
}

// Extract text from TXT file
func extractTXT(filePath string) (string, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return "", err
	}

	return string(data), nil
}

// Extract text from PDF file
func extractPDF(filePath string) (string, error) {

	file, reader, err := pdf.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()

	var result strings.Builder

	// Read all PDF pages
	for pageNumber := 1; pageNumber <= reader.NumPage(); pageNumber++ {

		page := reader.Page(pageNumber)

		if page.V.IsNull() {
			continue
		}

		pageText, err := page.GetPlainText(nil)
		if err != nil {
			return "", fmt.Errorf(
				"error reading PDF page %d: %w",
				pageNumber,
				err,
			)
		}

		result.WriteString(pageText)
		result.WriteString("\n")
	}

	return result.String(), nil
}

func extractDOCX(filePath string) (string, error) {

	
	reader, err := zip.OpenReader(filePath)
	if err != nil {
		return "", err
	}
	defer reader.Close()

	
	for _, file := range reader.File {

		if file.Name != "word/document.xml" {
			continue
		}

		rc, err := file.Open()
		if err != nil {
			return "", err
		}

		var result strings.Builder

		decoder := xml.NewDecoder(rc)

		for {
			token, err := decoder.Token()

			if err == io.EOF {
				break
			}

			if err != nil {
				rc.Close()
				return "", err
			}

			switch value := token.(type) {

			case xml.CharData:
				result.Write([]byte(value))

			case xml.EndElement:
				if value.Name.Local == "p" {
					result.WriteString("\n")
				}
			}
		}

		rc.Close()

		return result.String(), nil
	}

	return "", errors.New("invalid DOCX: document.xml not found")
}
