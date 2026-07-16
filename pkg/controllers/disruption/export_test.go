package disruption

import "time"

func SetConsolidationTTL(d time.Duration) { consolidationTTL = d }
