package protocol

// ConversationField is the platform's observed metadata, not model execution
// state. Reference/revision identify an existing announcement section.
type ConversationField struct {
	BotRole   string `json:"bot_role,omitempty"`
	Name      string `json:"name"`
	Value     string `json:"value"`
	Reference string `json:"reference,omitempty"`
	Revision  int    `json:"revision,omitempty"`
}

type ConversationAccess struct {
	Name         string `json:"name"`
	BotRole      string `json:"bot_role"`
	ReadAll      bool   `json:"read_all"`
	ReadAllKnown bool   `json:"read_all_known"`
}

type ConversationChange struct {
	ID    string `json:"id"`
	Field string `json:"field"`
	Value string `json:"value"`
}
