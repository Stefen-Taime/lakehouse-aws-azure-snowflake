package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gopkg.in/yaml.v3"
	"strings"
)

// ──────────────────────────────────────────────
// Models
// ──────────────────────────────────────────────

type ServiceOrder struct {
	WorkOrderID       string  `json:"work_order_id"`
	CreatedAt         string  `json:"created_at"`
	UpdatedAt         string  `json:"updated_at"`
	Status            string  `json:"status"`
	ServiceCentreID   string  `json:"service_centre_id"`
	Brand             string  `json:"brand"`
	Province          string  `json:"province"`
	TechnicianID      string  `json:"technician_id"`
	CustomerID        string  `json:"customer_id"`
	VehicleVIN        string  `json:"vehicle_vin"`
	GlassType         string  `json:"glass_type"`
	ServiceType       string  `json:"service_type"`
	AdasRequired      bool    `json:"adas_required"`
	JobDurationMin    int     `json:"job_duration_minutes"`
	AmountChargedCAD  float64 `json:"amount_charged_cad"`
	PaymentType       string  `json:"payment_type"`
	InsurerCode       string  `json:"insurer_code,omitempty"`
}

type ScenariosConfig struct {
	Defaults      Defaults                 `yaml:"defaults"`
	Seasons       map[string]Season        `yaml:"seasons"`
	Distributions map[string]map[string]float64 `yaml:"distributions"`
}

type Defaults struct {
	BaseJobsPerCentrePerDay int `yaml:"base_jobs_per_centre_per_day"`
	ActiveCentres           int `yaml:"active_centres"`
	EmissionIntervalMin     int `yaml:"emission_interval_minutes"`
}

type Season struct {
	Months     []int   `yaml:"months"`
	Multiplier float64 `yaml:"multiplier"`
}

// ──────────────────────────────────────────────
// Weighted random selection
// ──────────────────────────────────────────────

func weightedRandom(dist map[string]float64) string {
	r := rand.Float64()
	cumulative := 0.0
	for key, weight := range dist {
		cumulative += weight
		if r <= cumulative {
			return key
		}
	}
	// Fallback — return first key
	for key := range dist {
		return key
	}
	return ""
}

// ──────────────────────────────────────────────
// Generators
// ──────────────────────────────────────────────

func generateVIN() string {
	chars := "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
	vin := make([]byte, 17)
	for i := range vin {
		vin[i] = chars[rand.Intn(len(chars))]
	}
	return string(vin)
}

func generateID(prefix string) string {
	return fmt.Sprintf("%s-%06d", prefix, rand.Intn(999999))
}

func getSeasonMultiplier(cfg ScenariosConfig, now time.Time) float64 {
	month := int(now.Month())
	for _, season := range cfg.Seasons {
		for _, m := range season.Months {
			if m == month {
				return season.Multiplier
			}
		}
	}
	return 1.0
}

func calculateAmount(glassType, serviceType string, adasRequired bool) float64 {
	switch {
	case serviceType == "REPAIR":
		return 80.0 + rand.Float64()*70.0 // $80-$150

	case glassType == "WINDSHIELD" && adasRequired:
		return 900.0 + rand.Float64()*600.0 // $900-$1500

	case glassType == "WINDSHIELD":
		return 300.0 + rand.Float64()*300.0 // $300-$600

	case glassType == "SIDE_WINDOW" || glassType == "REAR_WINDOW":
		return 200.0 + rand.Float64()*300.0 // $200-$500

	case glassType == "SUNROOF":
		return 400.0 + rand.Float64()*400.0 // $400-$800

	default:
		return 300.0 + rand.Float64()*200.0
	}
}

func calculateDuration(glassType, serviceType string, adasRequired bool) int {
	switch {
	case serviceType == "REPAIR":
		return 30 + rand.Intn(16) // 30-45 min

	case glassType == "WINDSHIELD" && adasRequired:
		return 180 + rand.Intn(61) // 180-240 min

	case glassType == "WINDSHIELD":
		return 120 + rand.Intn(61) // 120-180 min

	case glassType == "SIDE_WINDOW" || glassType == "REAR_WINDOW":
		return 60 + rand.Intn(31) // 60-90 min

	case glassType == "SUNROOF":
		return 120 + rand.Intn(121) // 120-240 min

	default:
		return 90 + rand.Intn(61)
	}
}

func generateServiceOrder(cfg ScenariosConfig, now time.Time) ServiceOrder {
	brand := weightedRandom(cfg.Distributions["brands"])
	province := weightedRandom(cfg.Distributions["provinces"])
	glassType := weightedRandom(cfg.Distributions["glass_type"])
	serviceType := weightedRandom(cfg.Distributions["service_type"])
	paymentType := weightedRandom(cfg.Distributions["payment_type"])

	// ADAS: 45% of 2020+ vehicles
	adasRequired := false
	if serviceType == "REPLACE" && glassType == "WINDSHIELD" {
		adasRequired = rand.Float64() < 0.45
	}

	// If ADAS and camera affected → force REPLACE
	if adasRequired {
		serviceType = "REPLACE"
	}

	amount := calculateAmount(glassType, serviceType, adasRequired)
	duration := calculateDuration(glassType, serviceType, adasRequired)

	insurerCode := ""
	if paymentType == "INSURANCE" {
		insurerCode = weightedRandom(cfg.Distributions["insurers"])
	}

	// Status distribution: 70% COMPLETED, 10% SCHEDULED, 10% IN_PROGRESS, 5% CANCELLED, 5% ESCALATED
	statusRoll := rand.Float64()
	status := "COMPLETED"
	switch {
	case statusRoll < 0.10:
		status = "SCHEDULED"
	case statusRoll < 0.20:
		status = "IN_PROGRESS"
	case statusRoll < 0.25:
		status = "CANCELLED"
	case statusRoll < 0.30:
		status = "ESCALATED"
	}

	createdAt := now.Add(-time.Duration(rand.Intn(480)) * time.Minute)

	return ServiceOrder{
		WorkOrderID:      generateID("WO"),
		CreatedAt:        createdAt.Format(time.RFC3339),
		UpdatedAt:        now.Format(time.RFC3339),
		Status:           status,
		ServiceCentreID:  fmt.Sprintf("SC-%03d", rand.Intn(cfg.Defaults.ActiveCentres)+1),
		Brand:            brand,
		Province:         province,
		TechnicianID:     generateID("TECH"),
		CustomerID:       generateID("CUST"),
		VehicleVIN:       generateVIN(),
		GlassType:        glassType,
		ServiceType:      serviceType,
		AdasRequired:     adasRequired,
		JobDurationMin:   duration,
		AmountChargedCAD: float64(int(amount*100)) / 100, // Round to 2 decimals
		PaymentType:      paymentType,
		InsurerCode:      insurerCode,
	}
}

// ──────────────────────────────────────────────
// S3 upload
// ──────────────────────────────────────────────

func uploadBatchToS3(ctx context.Context, client *s3.Client, bucket string, orders []ServiceOrder, now time.Time) error {
	data, err := json.MarshalIndent(orders, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal error: %w", err)
	}

	key := fmt.Sprintf("service_orders/%s/%s/batch_%d.json",
		now.Format("2006/01/02"),
		now.Format("15"),
		now.UnixMilli(),
	)

	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(key),
		Body:        strings.NewReader(string(data)),
		ContentType: aws.String("application/json"),
	})
	if err != nil {
		return fmt.Errorf("S3 upload error: %w", err)
	}

	log.Printf("Uploaded %d orders to s3://%s/%s", len(orders), bucket, key)
	return nil
}

// ──────────────────────────────────────────────
// Main
// ──────────────────────────────────────────────

func main() {
	rand.New(rand.NewSource(time.Now().UnixNano()))

	// Load scenarios config
	configData, err := os.ReadFile("scenarios.yaml")
	if err != nil {
		log.Fatalf("Failed to read scenarios.yaml: %v", err)
	}

	var cfg ScenariosConfig
	if err := yaml.Unmarshal(configData, &cfg); err != nil {
		log.Fatalf("Failed to parse scenarios.yaml: %v", err)
	}

	// S3 bucket from env
	bucket := os.Getenv("S3_BUCKET_RAW")
	if bucket == "" {
		bucket = "vitrex-poc-dev-raw"
	}

	// AWS config
	awsCfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion(os.Getenv("AWS_REGION")),
	)
	if err != nil {
		log.Fatalf("Failed to load AWS config: %v", err)
	}
	s3Client := s3.NewFromConfig(awsCfg)

	// Graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	interval := time.Duration(cfg.Defaults.EmissionIntervalMin) * time.Minute
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	log.Printf("Service Orders Simulator started")
	log.Printf("  Bucket: %s", bucket)
	log.Printf("  Interval: %v", interval)
	log.Printf("  Active centres: %d", cfg.Defaults.ActiveCentres)
	log.Printf("  Base jobs/centre/day: %d", cfg.Defaults.BaseJobsPerCentrePerDay)

	var wg sync.WaitGroup

	// Generate first batch immediately
	emitBatch := func() {
		now := time.Now()
		multiplier := getSeasonMultiplier(cfg, now)

		// Jobs per interval = (base_per_day * centres * multiplier) / (24*60/interval_minutes)
		intervalsPerDay := float64(24*60) / float64(cfg.Defaults.EmissionIntervalMin)
		jobsPerInterval := int(float64(cfg.Defaults.BaseJobsPerCentrePerDay*cfg.Defaults.ActiveCentres) * multiplier / intervalsPerDay)

		// Add some randomness (+/- 20%)
		variance := float64(jobsPerInterval) * 0.2
		jobsPerInterval += int(rand.Float64()*variance*2 - variance)
		if jobsPerInterval < 1 {
			jobsPerInterval = 1
		}

		log.Printf("Generating %d orders (multiplier: %.1f)", jobsPerInterval, multiplier)

		orders := make([]ServiceOrder, jobsPerInterval)
		for i := 0; i < jobsPerInterval; i++ {
			orders[i] = generateServiceOrder(cfg, now)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := uploadBatchToS3(ctx, s3Client, bucket, orders, now); err != nil {
				log.Printf("ERROR: %v", err)
			}
		}()
	}

	// First batch
	emitBatch()

	// Loop
	for {
		select {
		case <-ticker.C:
			emitBatch()
		case <-sigChan:
			log.Println("Shutting down simulator...")
			cancel()
			wg.Wait()
			log.Println("Simulator stopped")
			return
		}
	}
}
