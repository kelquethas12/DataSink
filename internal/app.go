package internal

import (
	"VladimirMinion/internal/service"
	"VladimirMinion/security"
	"context"
)

type Services struct {
	Rabbit *service.Rabbit
	Click  *service.ClickHouse
}

func NewServices(authorizationsKeys *security.AuthorizationKeys) (*Services, error) {
	ctx := context.Background()
	rmq, err := service.NewRmq(ctx, authorizationsKeys.RabbitMQ.Lick)

	if err != nil {
		return nil, err
	}

	ch, err := service.NewCH(
		ctx,
		authorizationsKeys.ClickHouse.Link,
		authorizationsKeys.ClickHouse.Database,
		authorizationsKeys.ClickHouse.User,
		authorizationsKeys.ClickHouse.Password,
	)

	if err != nil {
		return nil, err
	}

	err = service.RunConsumer(ctx, rmq, ch, "logs", service.DefaultConsumerOptions())

	if err != nil {
		return nil, err
	}

	return &Services{
		rmq,
		ch,
	}, nil
}
