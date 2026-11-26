package model

type HideRule struct {
	Path string
	Hide string
	HSub bool
}

type Meta struct {
	ID                  uint       `json:"id" gorm:"primaryKey"`
	Path                string     `json:"path" gorm:"unique" binding:"required"`
	ReadUsers           []uint     `json:"read_users" gorm:"serializer:json"`
	ReadUsersSub        bool       `json:"read_users_sub"`
	WriteUsers          []uint     `json:"write_users" gorm:"serializer:json"`
	WriteUsersSub       bool       `json:"write_users_sub"`
	Password            string     `json:"password"`
	PSub                bool       `json:"p_sub"`
	Write               bool       `json:"write"`
	WSub                bool       `json:"w_sub"`
	Hide                string     `json:"hide"`
	HSub                bool       `json:"h_sub"`
	Readme              string     `json:"readme"`
	RSub                bool       `json:"r_sub"`
	StopReadme          bool       `json:"stop_readme"`
	Header              string     `json:"header"`
	HeaderSub           bool       `json:"header_sub"`
	StopHeader          bool       `json:"stop_header"`
	SourceNote          string     `json:"source_note"`
	SourceSub           bool       `json:"source_sub"`
	ArchivePasswords    []string   `json:"archive_passwords" gorm:"serializer:json"`
	ArchivePasswordsSub bool       `json:"archive_passwords_sub"`
	HideRules           []HideRule `json:"-" gorm:"-"`
}

// MetaGridUpdate contains only fields editable in the metadata grid.
// User access lists are managed separately by the single-record editor.
type MetaGridUpdate struct {
	ID                  uint     `json:"id" binding:"required"`
	Path                string   `json:"path" binding:"required"`
	Password            string   `json:"password"`
	PSub                bool     `json:"p_sub"`
	Write               bool     `json:"write"`
	WSub                bool     `json:"w_sub"`
	Hide                string   `json:"hide"`
	HSub                bool     `json:"h_sub"`
	Readme              string   `json:"readme"`
	RSub                bool     `json:"r_sub"`
	StopReadme          bool     `json:"stop_readme"`
	Header              string   `json:"header"`
	HeaderSub           bool     `json:"header_sub"`
	StopHeader          bool     `json:"stop_header"`
	SourceNote          string   `json:"source_note"`
	SourceSub           bool     `json:"source_sub"`
	ArchivePasswords    []string `json:"archive_passwords"`
	ArchivePasswordsSub bool     `json:"archive_passwords_sub"`
}
