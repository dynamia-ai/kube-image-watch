package format

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dynamia-ai/kube-image-watch/internal/image"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

var (
	// Matches Feishu / generic webhook token paths and query strings inline within arbitrary diagnostic strings.
	hookPathTokenRe = regexp.MustCompile(`(/hook/)([^\s"'?&/]+)(\?[^\s"']*)?`)
	urlInTextRe     = regexp.MustCompile(`https?://[^\s"']+`)
)

// LoadLocationOrUTC loads an IANA timezone name or falls back to UTC.
func LoadLocationOrUTC(tz string) *time.Location {
	if trimmed := strings.TrimSpace(tz); trimmed != "" {
		if loc, err := time.LoadLocation(trimmed); err == nil {
			return loc
		}
	}
	return time.UTC
}

// ContainerPrefix returns "[sidecar-init] ", "[init] ", or "" for container display.
func ContainerPrefix(isInit, isSidecarInit bool) string {
	if !isInit {
		return ""
	}
	if isSidecarInit {
		return "[sidecar-init] "
	}
	return "[init] "
}

// RuntimeGroupStyle customizes Markdown vs plain CLI table rendering of a ContainerRuntimeGroup.
type RuntimeGroupStyle struct {
	Markdown bool
}

// RuntimeGroup formats one ContainerRuntimeGroup consistently across Feishu cards, CLI tables, and dry-run output.
func RuntimeGroup(rg model.ContainerRuntimeGroup, isRegularInit bool, style RuntimeGroupStyle) string {
	revTag := "[旧版本]"
	if rg.IsTargetRev {
		if style.Markdown {
			revTag = "[目标版本]"
		} else {
			revTag = "[目标]"
		}
	}
	if rg.Revision != "" {
		if style.Markdown {
			if rg.IsTargetRev {
				revTag = fmt.Sprintf("[目标 rev %s]", rg.Revision)
			} else {
				revTag = fmt.Sprintf("[旧版本 rev %s]", rg.Revision)
			}
		} else {
			if rg.IsTargetRev {
				revTag = fmt.Sprintf("[目标 rev:%s]", rg.Revision)
			} else {
				revTag = fmt.Sprintf("[旧版 rev:%s]", rg.Revision)
			}
		}
	}

	var digests []string
	if rg.Digest != "" {
		digests = []string{rg.Digest}
	}
	imgText := image.FormatDisplay(rg.PodSpecImage, digests, false)
	if rg.Digest == "" {
		imgText += " (未拉取)"
	}

	var statusText string
	if isRegularInit {
		statusText = fmt.Sprintf("已执行 %d/%d", rg.CompletedPods, rg.TotalPods)
	} else {
		statusText = fmt.Sprintf("%d Ready / %d Running / %d Total", rg.ReadyPods, rg.RunningPods, rg.TotalPods)
	}

	if len(rg.WaitingReasons) > 0 {
		if style.Markdown {
			statusText += fmt.Sprintf(" (%s)", strings.Join(rg.WaitingReasons, ", "))
		} else {
			statusText += fmt.Sprintf(" [%s]", strings.Join(rg.WaitingReasons, ","))
		}
	}

	if style.Markdown {
		return fmt.Sprintf("%s `%s` — %s", revTag, imgText, statusText)
	}
	return fmt.Sprintf("%s %s -> %s", revTag, imgText, statusText)
}

// SanitizeText scrubs webhook tokens, URL query credentials, and configured secrets in place
// while preserving surrounding error messages and HTTP/network diagnostics.
func SanitizeText(text string, secrets ...string) string {
	if text == "" {
		return ""
	}
	out := text
	for _, rawSec := range secrets {
		sec := strings.TrimSpace(rawSec)
		if sec == "" {
			continue
		}
		// If sec is a full URL, replace it with its redacted URL (keeping scheme + host for diagnostics).
		if strings.HasPrefix(sec, "http://") || strings.HasPrefix(sec, "https://") {
			redactedURL := image.RedactWebhookURL(sec)
			out = strings.ReplaceAll(out, sec, redactedURL)
			// Also scrub the bare token segment if extracted.
			if u, err := url.Parse(sec); err == nil {
				parts := strings.Split(strings.Trim(u.Path, "/"), "/")
				if len(parts) > 0 && len(parts[len(parts)-1]) >= 4 {
					out = strings.ReplaceAll(out, parts[len(parts)-1], "***")
				}
			}
			continue
		}
		out = strings.ReplaceAll(out, sec, "***")
	}

	// Redact any inline /hook/<token> patterns and embedded webhook URLs.
	out = hookPathTokenRe.ReplaceAllString(out, "${1}***")
	out = urlInTextRe.ReplaceAllStringFunc(out, func(matched string) string {
		// Strip trailing punctuation from regex match before redacting.
		suffix := ""
		trimmed := matched
		for len(trimmed) > 0 {
			last := trimmed[len(trimmed)-1]
			if last == ')' || last == ']' || last == ',' || last == ';' || last == ':' {
				suffix = string(last) + suffix
				trimmed = trimmed[:len(trimmed)-1]
			} else {
				break
			}
		}
		if strings.Contains(trimmed, "/hook/") || strings.Contains(trimmed, "?") || strings.Contains(trimmed, "@") {
			return image.RedactWebhookURL(trimmed) + suffix
		}
		return matched
	})
	return out
}

// SanitizeAndTruncate scrubs sensitive tokens/URLs, collapses multi-line whitespace, and caps rune length.
func SanitizeAndTruncate(text string, maxRunes int, secrets ...string) string {
	sanitized := SanitizeText(text, secrets...)
	collapsed := strings.Join(strings.Fields(sanitized), " ")
	if collapsed == "" || maxRunes <= 0 {
		return collapsed
	}
	if utf8.RuneCountInString(collapsed) <= maxRunes {
		return collapsed
	}
	runes := []rune(collapsed)
	return string(runes[:maxRunes]) + "..."
}

// SanitizeError clones *url.Error with a redacted URL and recursively sanitizes wrapped error messages
// without losing error chain Diagnostics (e.g. connection refused, timeout, EOF).
func SanitizeError(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	var ue *url.Error
	if errors.As(err, &ue) && ue != nil && err.Error() == ue.Error() {
		inner := SanitizeError(ue.Err, secrets...)
		return &url.Error{
			Op:  ue.Op,
			URL: image.RedactWebhookURL(ue.URL),
			Err: inner,
		}
	}
	sanitizedMsg := SanitizeText(err.Error(), secrets...)
	if sanitizedMsg == err.Error() {
		return err
	}
	return sanitizedError{
		msg: sanitizedMsg,
	}
}

type sanitizedError struct {
	msg string
}

func (e sanitizedError) Error() string {
	return e.msg
}
