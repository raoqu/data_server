package model

type Connection struct {
	Type     string `json:"type" yaml:"type"`
	Host     string `json:"host" yaml:"host"`
	Port     int    `json:"port" yaml:"port"`
	Username string `json:"username" yaml:"username"`
	Password string `json:"password" yaml:"password"`
	Topic    string `json:"topic" yaml:"topic"`
}

type Source struct {
	Name       string      `json:"name" yaml:"name"`
	Connection *Connection `json:"connection,omitempty" yaml:"connection,omitempty"`
}

type DataSpec struct {
	Name     string `json:"name" yaml:"name"`
	Source   string `json:"source" yaml:"source"`
	Point    string `json:"point" yaml:"point"`
	Interval int64  `json:"interval" yaml:"interval"`
}

type SubscribeRequest struct {
	View   string     `json:"view"`
	Source []Source   `json:"source"`
	Data   []DataSpec `json:"data"`
}

type PushData struct {
	Name  string      `json:"name"`
	Value interface{} `json:"value"`
}

type PushMessage struct {
	View      string     `json:"view"`
	Data      []PushData `json:"data"`
	Timestamp string     `json:"timestamp"`
}

type ErrorMessage struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}
