# platform_common

A Go library with the infrastructure code shared by [auth](https://github.com/Prrromanssss/auth) and [chat-server](https://github.com/Prrromanssss/chat-server).

```
go get github.com/Prrromanssss/platform_common
```

## Packages

| Package | What is inside |
| --- | --- |
| `pkg/db` | Interfaces for a database client and a transaction manager |
| `pkg/db/pg` | PostgreSQL client on top of pgx |
| `pkg/db/transaction` | Transaction manager: commit, rollback, panic recovery, nested calls |
| `pkg/cache` | Redis client interface |
| `pkg/cache/redis` | Its implementation on top of redigo |
| `pkg/kafka` | Consumer group on top of sarama |
| `pkg/closer` | Closes resources on graceful shutdown |

## Example

Everything inside the handler runs in one transaction. An error rolls it back.

```go
txManager := transaction.NewTransactionManager(client.DB())

err := txManager.ReadCommitted(ctx, func(ctx context.Context) error {
	if err := userRepo.Create(ctx, user); err != nil {
		return err
	}

	return logRepo.Create(ctx, entry)
})
```
