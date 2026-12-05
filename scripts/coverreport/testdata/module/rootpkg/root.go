package rootpkg

func Called() int {
	return 1
}

func Unused() string {
	s := "x"
	s += "y"
	return s
}
