package cv
import(
	"strings"
	"unicode"
)
func normalizetext(text string) string{
	text =strings.ReplaceAll(text,"\r\n","\n")
	text =strings.ReplaceAll(text,"\r","\n")
	var result strings.Builder
	for _, r:=range text{
		if r==0{
			continue
		}
		if unicode.IsControl(r)&& r!='\n'&& r!='\t'{
			continue
		}
		result.WriteRune(r)

	}
	lines:=strings.Split(result.String(),"\n")
	for i,line :=range lines{
		lines[i]=strings.Join(strings.Fields(line)," ")
	}
	text = strings.Join(lines,"\n")
	return strings.TrimSpace(text)
}