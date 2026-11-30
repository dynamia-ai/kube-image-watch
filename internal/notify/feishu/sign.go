package feishu

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"strconv"
)

// Sign computes the Feishu Custom Bot v2 HMAC-SHA256 signature:
// key = "<timestamp>\n<secret>", msg = "".
func Sign(unixSeconds int64, secret string) (string, string) {
	ts := strconv.FormatInt(unixSeconds, 10)
	if secret == "" {
		return "", ""
	}
	stringToSign := ts + "\n" + secret
	mac := hmac.New(sha256.New, []byte(stringToSign))
	return ts, base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
