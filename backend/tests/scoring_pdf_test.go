package tests

import (
	"strings"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/services/scoring"
	"github.com/giraffesyo/pdf/pdftest"
)

func TestExtractPDFTextRealStructure(t *testing.T) {
	content := "BT /F1 12 Tf 72 720 Td (Smart Hiring PDF Test) Tj ET"

	pdfData := pdftest.Build(
		1,
		pdftest.Catalog(2),
		pdftest.Pages(3),
		pdftest.Page(
			2,
			4,
			`<< /Font << /F1 5 0 R >> >>`,
		),
		pdftest.Stream("", content),
		pdftest.Helvetica(),
	)

	got, err := scoring.ExtractPDFText(pdfData)
	if err != nil {
		t.Fatalf("ExtractPDFText returned error: %v", err)
	}

	expected := "Smart Hiring PDF Test"

	if !strings.Contains(got, expected) {
		t.Fatalf("ExtractPDFText() = %q, want it to contain %q", got, expected)
	}
}
