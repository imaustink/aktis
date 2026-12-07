// Package drivers wires each provider name (a Connection's spec.provider) to
// its driver package. One package per provider, each exporting
//
//	func Factory(cfg driver.ConnectionConfig) (driver.Driver, error)
//
// so porting or adding a provider touches its own package and, for a new
// one, one line here.
package drivers

import (
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/confluence"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/fastmail"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/gdrive"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/jazzhr"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/slack"
)

// Factories maps every provider the broker serves to its driver factory. A
// provider missing here is refused at bind time ("no driver implements
// provider"), never served with a stand-in.
func Factories() map[string]driver.Factory {
	return map[string]driver.Factory{
		"confluence": confluence.Factory,
		"slack":      slack.Factory,
		"gdrive":     gdrive.Factory,
		"jazzhr":     jazzhr.Factory,
		"fastmail":   fastmail.Factory,
	}
}
