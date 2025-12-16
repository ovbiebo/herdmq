package aol

type Factory interface {
	Create(dir string) (*Log, error)
}

type DefaultFactory struct {
	Options Options
}

func (f *DefaultFactory) Create(dir string) (*Log, error) {
	return New(dir, f.Options)
}
