// 职责: 按 OpenAI 公布的 ChatGPT 积分价目估算单次请求的千分之一积分消耗（仅用于展示）。
// 关联文件:
//   internal/server/biz/provider_quota/devin_checker.go
// 注意事项:
//   与 cpr-devin 0.8.32/src/credits.rs 保持一致：不收写缓存加价，写缓存 token 按普通输入计算。
//   估算值仅作参考，实际扣费以 ChatGPT 账单页面为准。

package devin

import "strings"

// creditRates returns milli-credits per 1M tokens: (input, cacheRead, output).
func creditRates(model string) (uint64, uint64, uint64) {
	lower := strings.ToLower(model)
	switch {
	case strings.Contains(lower, "6.3-astra"):
		return 200_000, 10_000, 1_000_000
	case strings.Contains(lower, "astra"):
		return 250_000, 25_000, 1_250_000
	case strings.Contains(lower, "luna"):
		return 2_500, 250, 12_500
	case strings.Contains(lower, "gpt-6-sol"):
		return 50_000, 5_000, 250_000
	default:
		return 50_000, 2_500, 250_000
	}
}

// EstimateCreditsMilli estimates consumption in milli-credits.
// input is total input tokens including cache_read and cache_write.
func EstimateCreditsMilli(model string, input, cacheRead, output uint64) uint64 {
	perInput, perRead, perOutput := creditRates(model)
	var uncached uint64
	if input > cacheRead {
		uncached = input - cacheRead
	}

	// Use float64-free wide accumulation via uint64 parts to avoid overflow on huge token counts.
	total := mulAddCheck(uncached, perInput, 0)
	total = mulAddCheck(cacheRead, perRead, total)
	total = mulAddCheck(output, perOutput, total)
	return total / 1_000_000
}

func mulAddCheck(a, b, acc uint64) uint64 {
	const maxUint64 = ^uint64(0)
	if a > 0 && b > maxUint64/a {
		return maxUint64
	}
	prod := a * b
	if prod > maxUint64-acc {
		return maxUint64
	}
	return acc + prod
}
