package service

// Level is the deployment level a service slot belongs to. It follows from the
// effective user id of the account that runs a command, not from an option.
type Level int

const (
	// LevelUser is the level of one account's service. It is the zero value, so
	// an Options literal without Level acts on the user level.
	LevelUser Level = iota
	// LevelSystem is the host-wide level, managed by root.
	LevelSystem
)

// LevelOf returns the level an account with the given effective user id acts
// on: 0 is the system level, any other value that account's user level.
func LevelOf(euid int) Level {
	if euid == 0 {
		return LevelSystem
	}
	return LevelUser
}

// String returns the word every output line uses for the level.
func (l Level) String() string {
	if l == LevelSystem {
		return "system"
	}
	return "user"
}

func levelFor(system bool) Level {
	if system {
		return LevelSystem
	}
	return LevelUser
}
