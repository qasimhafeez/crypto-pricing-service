package providers

import "context"

type Update struct{
	Symbol string
	Price float64
	Source string
}

type Provider interface{
	Run(ctx context.Context) (<-chan Update, error)
}
