package main

import (
	"encoding/json"
	"strings"
)

type verdict int

const (
	waiting verdict = iota
	output
	failed
	completed
)

type classifier struct {
	protocol string
	seen     map[int]bool
	finished map[int]bool
}

func (c *classifier) classify(event, data string) verdict {
	if event == "error" || (c.protocol == "responses" && event == "response.failed") {
		return failed
	}
	if strings.TrimSpace(data) == "[DONE]" {
		return completed
	}
	var obj map[string]any
	if json.Unmarshal([]byte(data), &obj) != nil || obj == nil {
		return waiting
	}
	if e := obj["error"]; e != nil && e != "" && e != false {
		return failed
	}
	if c.protocol == "responses" {
		return classifyResponses(event, obj)
	}
	choices, _ := obj["choices"].([]any)
	hasOutput := false
	for _, entry := range choices {
		choice := object(entry)
		idx, ok := choice["index"].(float64)
		if !ok {
			continue
		}
		i := int(idx)
		c.seen[i] = true
		if choice["finish_reason"] != nil && choice["finish_reason"] != "" {
			c.finished[i] = true
		}
		if effectiveDelta(object(choice["delta"])) {
			hasOutput = true
		}
	}
	if hasOutput {
		return output
	}
	// Choice counts are not known until the stream ends. A finish_reason for
	// one observed choice cannot establish that no further choices will arrive.
	return waiting
}

func (c *classifier) normalEOF() bool {
	if c.protocol != "chat" || len(c.seen) == 0 {
		return false
	}
	for i := range c.seen {
		if !c.finished[i] {
			return false
		}
	}
	return true
}

func object(v any) map[string]any { m, _ := v.(map[string]any); return m }
func nonempty(v any) bool         { s, ok := v.(string); return ok && len(s) > 0 }

func effectiveDelta(d map[string]any) bool {
	for _, key := range []string{"content", "reasoning_content", "reasoning", "refusal"} {
		if nonempty(d[key]) {
			return true
		}
	}
	if effectiveFunction(object(d["function_call"])) {
		return true
	}
	if calls, ok := d["tool_calls"].([]any); ok {
		for _, call := range calls {
			if effectiveFunction(object(object(call)["function"])) {
				return true
			}
		}
	}
	if audio := object(d["audio"]); nonempty(audio["data"]) || nonempty(audio["transcript"]) {
		return true
	}
	if parts, ok := d["content"].([]any); ok {
		for _, part := range parts {
			if effectivePart(object(part)) {
				return true
			}
		}
	}
	return false
}

func effectiveFunction(f map[string]any) bool { return nonempty(f["name"]) || nonempty(f["arguments"]) }
func effectivePart(p map[string]any) bool {
	switch p["type"] {
	case "text", "output_text", "reasoning_text", "summary_text":
		return nonempty(p["text"])
	case "refusal":
		return nonempty(p["refusal"])
	case "audio", "output_audio":
		return nonempty(p["data"]) || nonempty(p["audio"])
	case "image", "output_image":
		return nonempty(p["data"]) || nonempty(p["image_url"])
	}
	return false
}

func effectiveItem(item map[string]any) bool {
	switch item["type"] {
	case "function_call":
		return effectiveFunction(item)
	case "message", "reasoning":
		for _, key := range []string{"content", "summary"} {
			if parts, ok := item[key].([]any); ok {
				for _, part := range parts {
					if effectivePart(object(part)) {
						return true
					}
				}
			}
		}
	}
	return false
}

func classifyResponses(event string, obj map[string]any) verdict {
	typ, _ := obj["type"].(string)
	if typ == "error" || typ == "response.failed" {
		return failed
	}
	if event == "" {
		event = typ
	}
	for _, name := range []string{event, typ} {
		switch name {
		case "response.output_text.delta", "response.refusal.delta", "response.reasoning_text.delta", "response.reasoning_summary_text.delta", "response.function_call_arguments.delta", "response.audio.delta", "response.output_audio.delta", "response.audio.transcript.delta", "response.output_audio_transcript.delta":
			if nonempty(obj["delta"]) {
				return output
			}
		case "response.output_text.done", "response.reasoning_text.done", "response.reasoning_summary_text.done", "response.audio.transcript.done", "response.output_audio_transcript.done":
			if nonempty(obj["text"]) || nonempty(obj["transcript"]) {
				return output
			}
		case "response.refusal.done":
			if nonempty(obj["refusal"]) {
				return output
			}
		case "response.function_call_arguments.done":
			if effectiveFunction(obj) {
				return output
			}
		case "response.output_item.added", "response.output_item.done":
			if effectiveItem(object(obj["item"])) {
				return output
			}
		case "response.content_part.added", "response.content_part.done", "response.reasoning_summary_part.added", "response.reasoning_summary_part.done":
			if effectivePart(object(obj["part"])) {
				return output
			}
		case "response.completed", "response.incomplete":
			return completed
		}
	}
	return waiting
}
