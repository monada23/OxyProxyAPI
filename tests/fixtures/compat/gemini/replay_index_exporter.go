package executor

import (
	"encoding/json"
	"github.com/MoeForge/moego/ojson"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestOxyGeminiReplayIndexExport(t *testing.T) {
	decode := func(raw []byte) any {
		var value any
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	var cases []map[string]any
	for _, raw := range []string{
		`{"request":{"contents":[]}}`,
		`{"request":{"systemInstruction":{"parts":[{"text":"system"}]},"tools":[{"functionDeclarations":[{"parameters":{"properties":{"z":{"type":"integer"},"a":{"type":"string"}},"type":"object"},"name":"lookup"}]}],"toolConfig":{"functionCallingConfig":{"mode":"AUTO"}},"contents":[{"role":"user","parts":[{"text":"hello"}]},{"role":"model","parts":[{"thought":true,"text":"same","thoughtSignature":"first-native-signature"},{"thought":true,"text":"same","thoughtSignature":"second-native-signature"},{"text":"same","thoughtSignature":"visible-native-signature"}]},{"role":"user","parts":[{"text":"next"}]},{"role":"model","parts":[{"thought":true,"text":"same","thoughtSignature":"later-native-signature"}]}]}}`,
		`{"request":{"contents":[{"role":" USER ","parts":[{"text":"hello","extra_content":{"google":{"thought_signature":"ignored","other":true}}}]},{"role":"model","parts":[{"text":"answer","thought_signature":"also-ignored"}]}]}}`,
	} {
		input := []byte(raw)
		index := newAntigravityReplayRequestIndex(input)
		hashes := make([]string, len(index.contents)+1)
		for i := range hashes {
			hashes[i] = index.contextFingerprint(i)
		}
		doc := ojson.NewDoc(input)
		for ci, content := range index.contents {
			for pi := range content.parts {
				for _, field := range []string{"thoughtSignature", "thought_signature"} {
					_ = doc.Delete("request.contents." + strconv.Itoa(ci) + ".parts." + strconv.Itoa(pi) + "." + field)
				}
			}
		}
		replay := doc.Bytes()
		result, _ := applyAntigravityReasoningReplayItems(replay, antigravityReasoningReplayItemsFromRequest(input), nil)
		cases = append(cases, map[string]any{"input": decode(input), "hashes": hashes, "replay": decode(replay), "restored": decode(result)})
	}
	data, err := json.MarshalIndent(map[string]any{"sha": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "cases": cases}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(os.Getenv("OXY_FIXTURE_OUT"), "replay-index.json"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
}
