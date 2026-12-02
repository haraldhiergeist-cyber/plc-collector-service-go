module github.com/haraldhiergeist-cyber/plc-collector-service-go

go 1.27

// PLC4X upstream v1.0.0 source commit (nested Go module has no v1.0.0 module tag).
require github.com/apache/plc4x/plc4go v0.0.0-20260903214111-ea229918f5d0

require (
	github.com/fatih/color v1.19.0 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.22 // indirect
	github.com/rs/zerolog v1.35.1 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
)

replace github.com/apache/plc4x/plc4go => github.com/haraldhiergeist-cyber/plc4x/plc4go v0.0.0-20261128184014-059f93be02d2
