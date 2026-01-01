package upstream

import "data_server/internal/model"

type Binding struct {
	View     string
	DataName string
	Point    string
}

type Manager interface {
	EnsureConnection(srcName string, cfg model.Connection) (string, error)
	AddBinding(connKey string, b Binding)
	RemoveView(view string)
	Stats() (connections int, bindings int)
}
