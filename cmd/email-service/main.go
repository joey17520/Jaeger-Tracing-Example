package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"

	"tracing-demo/gen/email"
	"tracing-demo/internal/tracing"
)

type emailServer struct {
	email.UnimplementedEmailServiceServer
}

func (s *emailServer) SendWelcomeEmail(ctx context.Context, req *email.SendWelcomeEmailRequest) (*email.SendWelcomeEmailResponse, error) {
	tracer := otel.Tracer("email-service")
	ctx, span := tracer.Start(ctx, "SendWelcomeEmail")
	defer span.End()

	span.SetAttributes(
		attribute.String("user.id", req.GetUserId()),
		attribute.String("user.email", req.GetEmail()),
		attribute.String("user.name", req.GetName()),
		attribute.String("email.template", "welcome"),
	)

	// Simulate email processing
	span.AddEvent("email_processing_start")
	time.Sleep(75 * time.Millisecond)

	// Validate input
	if req.GetEmail() == "" {
		span.RecordError(ErrInvalidEmail)
		return nil, ErrInvalidEmail
	}

	// Simulate email sending
	emailID := generateEmailID()
	span.AddEvent("email_sent", trace.WithAttributes(
		attribute.String("email.id", emailID),
	))

	log.Printf("📧 Welcome email sent to %s (%s)", req.GetName(), req.GetEmail())

	return &email.SendWelcomeEmailResponse{
		Success: true,
		Message: "Welcome email sent successfully",
		EmailId: emailID,
	}, nil
}

func (s *emailServer) SendNotification(ctx context.Context, req *email.SendNotificationRequest) (*email.SendNotificationResponse, error) {
	tracer := otel.Tracer("email-service")
	ctx, span := tracer.Start(ctx, "SendNotification")
	defer span.End()

	span.SetAttributes(
		attribute.String("user.id", req.GetUserId()),
		attribute.String("notification.subject", req.GetSubject()),
		attribute.String("notification.type", req.GetNotificationType()),
		attribute.Int("content.length", len(req.GetContent())),
	)

	// Simulate notification processing
	span.AddEvent("notification_processing_start")
	time.Sleep(50 * time.Millisecond)

	// Validate input
	if req.GetSubject() == "" {
		span.RecordError(ErrInvalidSubject)
		return nil, ErrInvalidSubject
	}

	notificationID := generateNotificationID()
	span.AddEvent("notification_sent", trace.WithAttributes(
		attribute.String("notification.id", notificationID),
	))

	log.Printf("🔔 Notification sent to user %s: %s", req.GetUserId(), req.GetSubject())

	return &email.SendNotificationResponse{
		Success:        true,
		Message:        "Notification sent successfully",
		NotificationId: notificationID,
	}, nil
}

func generateEmailID() string {
	return "email-" + time.Now().Format("20060102150405")
}

func generateNotificationID() string {
	return "notif-" + time.Now().Format("20060102150405")
}

// Custom errors
var (
	ErrInvalidEmail   = &EmailError{Message: "invalid email address", Code: "INVALID_EMAIL"}
	ErrInvalidSubject = &EmailError{Message: "invalid subject", Code: "INVALID_SUBJECT"}
)

type EmailError struct {
	Message string
	Code    string
}

func (e *EmailError) Error() string {
	return e.Message
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize tracing
	tp, err := tracing.InitTracerWithRetry(ctx, tracing.Config{
		ServiceName:    "email-service",
		ServiceVersion: "1.0.0",
		Environment:    getEnv("ENVIRONMENT", "development"),
		OTLPEndpoint:   getEnv("OTLP_ENDPOINT", "jaeger:4317"),
		EnableMetrics:  true,
		SamplingRatio:  1.0,
	}, 5)
	if err != nil {
		log.Fatalf("Failed to initialize tracing: %v", err)
	}
	defer tp.Shutdown(context.Background())

	// 使用 OpenTelemetry StatsHandler 创建 gRPC 服务器
	s := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)
	email.RegisterEmailServiceServer(s, &emailServer{})

	// Start gRPC server
	lis, err := net.Listen("tcp", ":8082")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	go func() {
		log.Println("🚀 Email Service (gRPC) starting on :8082")
		if err := s.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("Shutting down server...")

	s.GracefulStop()
	log.Println("Server exited")
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
