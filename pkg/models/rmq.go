package models

type RabbitMsg struct {
	Database string    `json:"database"`
	Table    string    `json:"table"`
	Objects  []Objects `json:"objects"`
}

type Objects struct {
	ColumnName string `json:"column_name"`
	Value      any    `json:"value"`
}
