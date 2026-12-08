package utils

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"text/template"
)

func CreateTemplate(templateName, text string) (*template.Template, error) {
	tmpl, err := template.New(templateName).Parse(text)
	if err != nil {
		return nil, fmt.Errorf("parse sample config template err: %+v", err)
	}
	return tmpl, nil
}

func RenderTemplate(tmpl *template.Template, maps map[string]string) (*os.File, error) {
	tmpf, err := os.CreateTemp("", "tmp")
	if err != nil {
		return nil, fmt.Errorf("create tmp config file err: %+v", err)
	}
	err = tmpl.Execute(tmpf, maps)
	if err != nil {
		return nil, fmt.Errorf("render sample config template err: %+v", err)
	}
	return tmpf, nil
}

// TOMLStringArray renders string filters without modifying the caller's slice.
func TOMLStringArray(values []string) string {
	quoted := make([]string, len(values))
	for i, value := range values {
		encoded, _ := json.Marshal(value)
		// JSON allows a literal DEL in a string; TOML requires an escape.
		quoted[i] = strings.ReplaceAll(string(encoded), "\x7f", `\u007f`)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}
