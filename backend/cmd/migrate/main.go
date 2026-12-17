package main

import (
	"context"
	"flag"
	"log"
	"time"

	"github.com/joho/godotenv"

	postgresdb "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/postgres"
	"github.com/Romio0/Smart_Hiring_IOT/backend/migrations"
)

func main() {
	baseline := flag.Int64("baseline", 0, "record existing migrations without executing them")
	flag.Parse()

	if err := godotenv.Load(); err != nil {
		_ = godotenv.Load("../.env")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := postgresdb.NewPool(ctx)
	if err != nil {
		log.Fatalf("database connection failed: %v", err)
	}
	defer pool.Close()

	if *baseline > 0 {
		if err := migrations.Baseline(ctx, pool, *baseline); err != nil {
			log.Fatalf("baseline failed: %v", err)
		}
		log.Printf("baseline completed through version %d", *baseline)
		return
	}

	if err := migrations.Up(ctx, pool); err != nil {
		log.Fatalf("migration failed: %v", err)
	}

	log.Println("migrations completed successfully")
}
