package tracing

import (
	"context"
	"fmt"
	"log"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
)

// Config 持有 OpenTelemetry 的配置
type Config struct {
	ServiceName    string
	ServiceVersion string
	Environment    string
	OTLPEndpoint   string
	EnableMetrics  bool
	SamplingRatio  float64
}

// TracerProvider 包裹了 OpenTelemetry TracerProvider
type TracerProvider struct {
	tp *sdktrace.TracerProvider
	mp *metric.MeterProvider
}

// NewTracerProvider 创建一个新的 TracerProvider 并使用 OTLP 导出器
func NewTracerProvider(ctx context.Context, cfg Config) (*TracerProvider, error) {
	// 创建OTLP trace导出器
	traceExporter, err := otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpoint(cfg.OTLPEndpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create trace exporter: %w", err)
	}

	// 创建具有服务属性的资源
	res, err := resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName(cfg.ServiceName),
			semconv.ServiceVersion(cfg.ServiceVersion),
			attribute.String("environment", cfg.Environment),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create resource: %w", err)
	}

	// 创建具有批处理跨度处理器的追踪器提供程序
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.TraceIDRatioBased(cfg.SamplingRatio)),
	)

	var mp *metric.MeterProvider
	if cfg.EnableMetrics {
		// 创建OTLP metric导出器
		metricExporter, err := otlpmetricgrpc.New(ctx,
			otlpmetricgrpc.WithEndpoint(cfg.OTLPEndpoint),
			otlpmetricgrpc.WithInsecure(),
		)
		if err != nil {
			return nil, fmt.Errorf("failed to create metric exporter: %w", err)
		}

		mp = metric.NewMeterProvider(
			metric.WithResource(res),
			metric.WithReader(metric.NewPeriodicReader(metricExporter)),
		)
		otel.SetMeterProvider(mp)
	}

	// 设置全局跟踪器提供程序和传播器
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	log.Printf("TracerProvider initialized for service: %s", cfg.ServiceName)
	return &TracerProvider{tp: tp, mp: mp}, nil
}

// 优雅关闭会关闭跟踪提供程序
func (tp *TracerProvider) Shutdown(ctx context.Context) error {
	var errs []error

	if err := tp.tp.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("failed to shutdown tracer provider: %w", err))
	}

	if tp.mp != nil {
		if err := tp.mp.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("failed to shutdown meter provider: %w", err))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("shutdown errors: %v", errs)
	}

	return nil
}

// 追踪器返回具有给定名称的追踪器
func (tp *TracerProvider) Tracer(name string) trace.Tracer {
	return tp.tp.Tracer(name)
}

// InitTracerWithRetry 使用重试逻辑初始化跟踪器
func InitTracerWithRetry(ctx context.Context, cfg Config, maxRetries int) (*TracerProvider, error) {
	var tp *TracerProvider
	var err error

	for i := 0; i < maxRetries; i++ {
		tp, err = NewTracerProvider(ctx, cfg)
		if err == nil {
			return tp, nil
		}

		log.Printf("Failed to initialize tracer (attempt %d/%d): %v", i+1, maxRetries, err)

		if i < maxRetries-1 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(i+1) * time.Second):
				// Exponential backoff
			}
		}
	}

	return nil, fmt.Errorf("failed to initialize tracer after %d attempts: %w", maxRetries, err)
}
