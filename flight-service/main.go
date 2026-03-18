package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"encoding/json"

	"github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "flight-service/proto/flight"
)

type server struct {
	pb.UnimplementedFlightServiceServer
	db    *sql.DB
	redis *redis.Client
}

func (s *server) SearchFlights(ctx context.Context, req *pb.SearchFlightsRequest) (*pb.SearchFlightsResponse, error) {
	cacheKey := fmt.Sprintf("search:%s:%s:%s", req.Origin, req.Destination, req.Date)
	if s.redis != nil {
		val, err := s.redis.Get(ctx, cacheKey).Result()
		if err == nil {
			log.Printf("Cache hit for %s", cacheKey)
			var flights []*pb.Flight
			if err := json.Unmarshal([]byte(val), &flights); err == nil {
				return &pb.SearchFlightsResponse{Flights: flights}, nil
			}
		} else {
			log.Printf("Cache miss for %s", cacheKey)
		}
	}

	query := `
		SELECT id, flight_number, airline, origin, destination, departure_time, arrival_time, total_seats, available_seats, price, status
		FROM flights
		WHERE origin = $1 AND destination = $2 AND status = 'SCHEDULED'
	`
	args := []interface{}{req.Origin, req.Destination}

	if req.Date != "" {
		query += " AND departure_date = $3"
		args = append(args, req.Date)
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to query flights: %v", err)
	}
	defer rows.Close()

	var flights []*pb.Flight
	for rows.Next() {
		var f pb.Flight
		var depTime, arrTime time.Time
		var statusStr string
		if err := rows.Scan(&f.Id, &f.FlightNumber, &f.Airline, &f.Origin, &f.Destination, &depTime, &arrTime, &f.TotalSeats, &f.AvailableSeats, &f.Price, &statusStr); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to scan flight: %v", err)
		}
		f.DepartureTime = timestamppb.New(depTime)
		f.ArrivalTime = timestamppb.New(arrTime)
		f.Status = pb.FlightStatus(pb.FlightStatus_value[statusStr])
		flights = append(flights, &f)
	}

	if s.redis != nil {
		if data, err := json.Marshal(flights); err == nil {
			s.redis.Set(ctx, cacheKey, data, 5*time.Minute)
		}
	}

	return &pb.SearchFlightsResponse{Flights: flights}, nil
}

func (s *server) GetFlight(ctx context.Context, req *pb.GetFlightRequest) (*pb.GetFlightResponse, error) {
	cacheKey := fmt.Sprintf("flight:%s", req.Id)
	if s.redis != nil {
		val, err := s.redis.Get(ctx, cacheKey).Result()
		if err == nil {
			log.Printf("Cache hit for %s", cacheKey)
			var f pb.Flight
			if err := json.Unmarshal([]byte(val), &f); err == nil {
				return &pb.GetFlightResponse{Flight: &f}, nil
			}
		} else {
			log.Printf("Cache miss for %s", cacheKey)
		}
	}

	query := `
		SELECT id, flight_number, airline, origin, destination, departure_time, arrival_time, total_seats, available_seats, price, status
		FROM flights
		WHERE id = $1
	`
	var f pb.Flight
	var depTime, arrTime time.Time
	var statusStr string
	err := s.db.QueryRowContext(ctx, query, req.Id).Scan(&f.Id, &f.FlightNumber, &f.Airline, &f.Origin, &f.Destination, &depTime, &arrTime, &f.TotalSeats, &f.AvailableSeats, &f.Price, &statusStr)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, status.Errorf(codes.NotFound, "flight not found")
		}
		return nil, status.Errorf(codes.Internal, "failed to query flight: %v", err)
	}
	f.DepartureTime = timestamppb.New(depTime)
	f.ArrivalTime = timestamppb.New(arrTime)
	f.Status = pb.FlightStatus(pb.FlightStatus_value[statusStr])

	if s.redis != nil {
		if data, err := json.Marshal(&f); err == nil {
			s.redis.Set(ctx, cacheKey, data, 5*time.Minute)
		}
	}

	return &pb.GetFlightResponse{Flight: &f}, nil
}

func (s *server) invalidateCache(ctx context.Context, flightId string) {
	if s.redis == nil {
		return
	}
	s.redis.Del(ctx, fmt.Sprintf("flight:%s", flightId))
	
	// Invalidate all search caches
	iter := s.redis.Scan(ctx, 0, "search:*", 0).Iterator()
	for iter.Next(ctx) {
		s.redis.Del(ctx, iter.Val())
	}
}

func (s *server) ReserveSeats(ctx context.Context, req *pb.ReserveSeatsRequest) (*pb.ReserveSeatsResponse, error) {
	// Check for idempotency
	var existingId string
	err := s.db.QueryRowContext(ctx, "SELECT id FROM seat_reservations WHERE booking_id = $1", req.BookingId).Scan(&existingId)
	if err == nil {
		// Reservation already exists, return success
		return &pb.ReserveSeatsResponse{Success: true}, nil
	} else if err != sql.ErrNoRows {
		return nil, status.Errorf(codes.Internal, "failed to check existing reservation: %v", err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to begin transaction: %v", err)
	}
	defer tx.Rollback()

	// Check available seats
	var availableSeats int
	err = tx.QueryRowContext(ctx, "SELECT available_seats FROM flights WHERE id = $1 FOR UPDATE", req.FlightId).Scan(&availableSeats)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, status.Errorf(codes.NotFound, "flight not found")
		}
		return nil, status.Errorf(codes.Internal, "failed to query flight: %v", err)
	}

	if availableSeats < int(req.SeatCount) {
		return nil, status.Errorf(codes.ResourceExhausted, "not enough seats available")
	}

	// Update available seats
	_, err = tx.ExecContext(ctx, "UPDATE flights SET available_seats = available_seats - $1 WHERE id = $2", req.SeatCount, req.FlightId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to update seats: %v", err)
	}

	// Create reservation
	_, err = tx.ExecContext(ctx, "INSERT INTO seat_reservations (flight_id, booking_id, seat_count, status) VALUES ($1, $2, $3, 'ACTIVE')", req.FlightId, req.BookingId, req.SeatCount)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to create reservation: %v", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to commit transaction: %v", err)
	}

	s.invalidateCache(ctx, req.FlightId)

	return &pb.ReserveSeatsResponse{Success: true}, nil
}

func (s *server) ReleaseReservation(ctx context.Context, req *pb.ReleaseReservationRequest) (*pb.ReleaseReservationResponse, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to begin transaction: %v", err)
	}
	defer tx.Rollback()

	var flightId string
	var seatCount int
	err = tx.QueryRowContext(ctx, "SELECT flight_id, seat_count FROM seat_reservations WHERE booking_id = $1 AND status = 'ACTIVE' FOR UPDATE", req.BookingId).Scan(&flightId, &seatCount)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, status.Errorf(codes.NotFound, "active reservation not found")
		}
		return nil, status.Errorf(codes.Internal, "failed to query reservation: %v", err)
	}

	// Update reservation status
	_, err = tx.ExecContext(ctx, "UPDATE seat_reservations SET status = 'RELEASED' WHERE booking_id = $1", req.BookingId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to update reservation: %v", err)
	}

	// Restore available seats
	_, err = tx.ExecContext(ctx, "UPDATE flights SET available_seats = available_seats + $1 WHERE id = $2", seatCount, flightId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to update seats: %v", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to commit transaction: %v", err)
	}

	s.invalidateCache(ctx, flightId)

	return &pb.ReleaseReservationResponse{Success: true}, nil
}

func authInterceptor(apiKey string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Errorf(codes.Unauthenticated, "metadata is not provided")
		}

		values := md["authorization"]
		if len(values) == 0 {
			return nil, status.Errorf(codes.Unauthenticated, "authorization token is not provided")
		}

		token := values[0]
		if strings.HasPrefix(token, "Bearer ") {
			token = strings.TrimPrefix(token, "Bearer ")
		}

		if token != apiKey {
			return nil, status.Errorf(codes.Unauthenticated, "invalid authorization token")
		}

		return handler(ctx, req)
	}
}

func runMigrations(db *sql.DB) error {
	driver, err := postgres.WithInstance(db, &postgres.Config{})
	if err != nil {
		return err
	}
	m, err := migrate.NewWithDatabaseInstance(
		"file://migrations",
		"postgres", driver)
	if err != nil {
		return err
	}
	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		return err
	}
	return nil
}

func main() {
	dbHost := os.Getenv("DB_HOST")
	dbPort := os.Getenv("DB_PORT")
	dbUser := os.Getenv("DB_USER")
	dbPassword := os.Getenv("DB_PASSWORD")
	dbName := os.Getenv("DB_NAME")
	grpcPort := os.Getenv("GRPC_PORT")
	apiKey := os.Getenv("API_KEY")
	redisSentinelAddrs := os.Getenv("REDIS_SENTINEL_ADDRS")
	redisMasterName := os.Getenv("REDIS_MASTER_NAME")

	if grpcPort == "" {
		grpcPort = "50051"
	}

	connStr := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable", dbHost, dbPort, dbUser, dbPassword, dbName)
	
	var db *sql.DB
	var err error
	for i := 0; i < 10; i++ {
		db, err = sql.Open("postgres", connStr)
		if err == nil {
			err = db.Ping()
			if err == nil {
				break
			}
		}
		log.Printf("Waiting for database... (%v)", err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	log.Println("Running migrations...")
	if err := runMigrations(db); err != nil {
		log.Fatalf("Failed to run migrations: %v", err)
	}
	log.Println("Migrations applied successfully")

	var rdb *redis.Client
	if redisSentinelAddrs != "" && redisMasterName != "" {
		rdb = redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:    redisMasterName,
			SentinelAddrs: strings.Split(redisSentinelAddrs, ","),
		})
		if err := rdb.Ping(context.Background()).Err(); err != nil {
			log.Printf("Failed to connect to Redis Sentinel: %v", err)
			rdb = nil
		} else {
			log.Println("Connected to Redis Sentinel")
		}
	}

	lis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	
	opts := []grpc.ServerOption{}
	if apiKey != "" {
		opts = append(opts, grpc.UnaryInterceptor(authInterceptor(apiKey)))
	}
	
	s := grpc.NewServer(opts...)
	pb.RegisterFlightServiceServer(s, &server{db: db, redis: rdb})
	log.Printf("server listening at %v", lis.Addr())
	if err := s.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
