module github.com/haraldhiergeist-cyber/plc-collector-service-go

go 1.27

require (
	// PLC4X upstream v1.0.0 source commit (nested Go module has no v1.0.0 module tag).
	github.com/apache/plc4x/plc4go v0.0.0-20260903214111-ea229918f5d0
	github.com/prometheus/client_golang v1.25.0
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/fatih/color v1.19.0 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.22 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.72.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	github.com/rs/zerolog v1.35.1 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/apache/plc4x/plc4go => github.com/haraldhiergeist-cyber/plc4x/plc4go v0.0.0-20261128184014-059f93be02d2
