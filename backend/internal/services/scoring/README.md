# Member 3 — CV Processing & Scoring

This package is deliberately isolated under `internal/services/scoring/`. It only imports the shared
`models` package and does not modify handlers, repositories, Kafka, Redis, workers, migrations, or shared
models.

## Public API

- `ScoreCandidate(job, CandidateInput)` calculates a versioned result.
- `ScoreApplication(job, application)` adapts the existing shared `models.Application`.
- `ExtractCVText(filename, bytes)` supports TXT, DOCX, and common text-based PDFs.
- `ExtractSkills`, `ExtractYearsExperience`, and `ExtractEducation` provide best-effort extraction.
- `NormalizeSkill` applies the API v1 alias table.
- `TextSimilarity` is a replaceable TF-IDF cosine baseline.

`CandidateInput` uses nil to mean a structured field was omitted. A non-nil empty skills slice is treated
as explicitly supplied and takes precedence over CV extraction. This matches the API contract.

## Worker integration contract

The Kafka worker can map the already-existing `kafka.ApplicationMessage` and `models.Job` into
`CandidateInput` without changing either type:

- `CVText` -> `CandidateInput.CVText`
- `Skills` -> nil if omitted, otherwise the supplied slice
- `YearsExperience` -> existing `*float64`
- `Education` -> nil if omitted, otherwise a pointer to the parsed `models.EducationLevel`

The returned `Result` contains score, breakdown, matched/missing skills, knock-out status, and job version.
The worker can map those fields onto its existing application result before calling the existing
`ScoreBatchRepository.BatchUpdateScores` and the agreed Redis ranking interface. This package does not
perform persistence, Kafka I/O, or Redis writes.

## CV parsing limitations

DOCX is read from `word/document.xml`; TXT is decoded as UTF-8. PDF support extracts common text-showing
operators from text-based PDFs, including common Flate-compressed streams. Scanned/image-only PDFs require
OCR and return an explicit extraction error. This parser is intentionally dependency-free so Member 3
does not need to change the shared `go.mod`; the team can agree on a dedicated PDF/OCR dependency later.

## Tests

Run from `backend/`:

```bash
go test ./internal/services/scoring/...
```
