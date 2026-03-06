# 🚀 Improvement Proposals: Revorest-Ray

This document outlines suggested improvements for the Revorest-Ray d-MRV scanning engine, organized by priority and feasibility.

---

## 🎯 Priority 1: Scientific Enhancement

### 1.1 Refine Allometric Models

**Current Implementation:**
```r
# Simple linear multiplier (03_process_dmrv_logic.R)
base_tc <- case_when(
  forest_type == "Intact Forest"      ~ (ndvi * 12), # Approx 400 tC/ha
  forest_type == "Regrowing / Secondary" ~ (ndvi * 6),  # Approx 200 tC/ha
  TRUE                                ~ (ndvi * 1)
)
base_tc * 3.67 # Convert to tCO2e
```

**Proposed Improvement:**

Implement full **Chave et al. (2014) pantropical allometric equation** with proper parameters:

```r
# Revised biomass estimation
estimate_biomass_chave <- function(wood_density, diameter, height) {
  # Chave et al. (2014) Pantropical equation
  # AGB = 0.0673 × (ρD²H)^0.976
  # where:
  #   ρ = Wood density (g/cm³)
  #   D = Diameter at breast height (cm)
  #   H = Tree height (m)

  agb_mg_ha <- 0.0673 * (wood_density * (diameter^2) * height)^0.976
  agb_t_ha <- agb_mg_ha / 1000  # Convert to tonnes/ha
  agb_co2e <- agb_t_ha * 3.67     # Convert to CO2e

  return(agb_co2e)
}
```

**Proxy Mapping Implementation:**

Map satellite-derived variables to allometric parameters:

| Allometric Parameter | Satellite Proxy | Implementation |
|-------------------|-------------------|-----------------|
| **Wood Density (ρ)** | NDVI Texture + Radar Backscatter | Species mixture proxy via texture analysis |
| **Diameter (D)** | Jucker et al. (2017) Architecture Model | Radar VH Standard Deviation |
| **Height (H)** | Sentinel-1 InSAR or GEDI (if available) | Direct height measurement |

**Benefits:**
- ✅ Scientifically validated equation
- ✅ Species-specific accuracy
- ✅ Reduced bias vs linear multiplier

---

### 1.2 Add Validation Layer

**Problem:** Current pipeline lacks ground truthing to validate satellite estimates.

**Proposed Architecture:**

```
┌─────────────────────────────────────┐
│  Satellite d-MRV (Current)       │
├─────────────────────────────────────┤
│  Field Ground Truthing (Add)      │  ← LiDAR / Drone / Manual plots
├─────────────────────────────────────┤
│  Cross-Validation & Calibrate     │  ← RMSE, bias correction
└─────────────────────────────────────┘
```

**Implementation:**

```r
# Cross-validation function
validate_satellite_estimates <- function(sat_biomass, field_biomass) {
  metrics <- list(
    rmse = sqrt(mean((sat_biomass - field_biomass)^2)),
    mae = mean(abs(sat_biomass - field_biomass)),
    bias = mean(sat_biomass - field_biomass),
    r_squared = cor(sat_biomass, field_biomass)^2
  )

  # Dynamic adjustment factor
  adjustment_factor <- mean(field_biomass) / mean(sat_biomass)

  return(list(
    metrics = metrics,
    adjustment_factor = adjustment_factor
  ))
}
```

**Data Sources:**
- **National Forest Inventory (NFI)** data for Indonesia
- **LiDAR campaigns** from research institutions
- **Drone photogrammetry** for high-precision validation
- **Manual plot measurements** (permanent sample plots)

**Benefits:**
- ✅ Quantified accuracy (RMSE, R²)
- ✅ Bias correction factors
- ✅ Confidence intervals for estimates

---

### 1.3 Seasonality & Phenology Handling

**Problem:** Tropical forests have seasonal patterns (monsoon, dry season) that affect NDVI readings.

**Proposed Solution:**

```r
# Seasonal anomaly calculation
calculate_ndvi_anomaly <- function(ndvi_history, current_ndvi) {
  # Extract seasonal baseline (rolling window)
  seasonal_mean <- rollapply(ndvi_history$ndvi, width = 30, mean, align = "right")
  seasonal_sd <- rollapply(ndvi_history$ndvi, width = 30, sd, align = "right")

  # Calculate z-score anomaly
  ndvi_anomaly <- (current_ndvi - seasonal_mean[length(seasonal_mean)]) /
                  (seasonal_sd[length(seasonal_sd)] + 0.01)

  return(ndvi_anomaly)
}

# Dynamic classification threshold
classify_with_seasonality <- function(ndvi_anomaly, radar_vh) {
  case_when(
    ndvi_anomaly > 1.5 & radar_vh > -15 ~ "Intact Forest",
    ndvi_anomaly > 0.5 & radar_vh > -18 ~ "Regrowing / Secondary",
    ndvi_anomaly > -0.5 ~ "Degraded / Gap",
    TRUE ~ "Non-Forest / Ground"
  )
}
```

**Benefits:**
- ✅ Reduced false positives during seasonal changes
- ✅ Early detection of anomalous events (fire, logging)
- ✅ More robust classification

---

## ⚡ Priority 2: Engineering Optimization

### 2.1 Parallel Processing (R)

**Current Problem:** Sequential processing of 13,000+ scanner units takes ~30 minutes.

**Proposed Solution:**

```r
library(furrr)

# Setup parallel processing
plan(multisession, workers = 8)

# Parallel biomass estimation
grid_res12_analyzed <- grid_res12 %>%
  mutate(
    micro_class = future_map2(
      ndvi_mean, radar_vh, classify_micro,
      .options = furrr_options(seed = TRUE)
    ),
    biomass_res12_co2e = future_map3(
      ndvi_mean, radar_vh, micro_class, estimate_biomass_micro,
      .options = furrr_options(seed = TRUE)
    )
  )

# Expected speedup: 6-8x for 8-core machine
# Processing time: ~30 min → ~4-5 min
```

**Benefits:**
- ✅ 6-8x faster processing
- ✅ Enable daily monitoring (vs weekly)
- ✅ Efficient use of multi-core systems

---

### 2.2 Spatial Caching Layer

**Current Problem:** Every request triggers satellite data fetch + recalculation (~30 min).

**Proposed Architecture:**

```
┌──────────────┐
│  User Query  │
└──────┬───────┘
       │
       ├──> Redis Cache (Hexagon Hash) ──> Hit?
       │                                   Yes → Return cached (~10ms)
       │                                   No  → Calc → Cache → Return (~50ms + 30min)
       │
       └──> Google Earth Engine
```

**Implementation (Go Backend):**

```go
// Cache hexagon data
func GetHexagonWithCache(h3Index string) (HexagonData, error) {
    // Check Redis cache
    cached, err := redis.Get("hexagon:" + h3Index)
    if err == nil {
        return cached, nil  // Cache hit (~10ms)
    }

    // Cache miss - fetch from database
    data, err := postGIS.QueryHexagon(h3Index)
    if err != nil {
        return nil, err
    }

    // Cache result for 14 days (Sentinel revisit cycle)
    redis.Set("hexagon:"+h3Index, data, 14*24*time.Hour)

    return data, nil
}
```

**Cache Invalidation Strategy:**

```r
# Invalidate cache when new data arrives
invalidate_cache <- function(h3_parent) {
  # 1. Process new satellite data
  new_result <- process_dmrv_logic(h3_parent)

  # 2. Call Go backend to invalidate cache
  httr::POST(
    "http://localhost:8080/api/cache/invalidate",
    body = list(h3_index = h3_parent),
    encode = "json"
  )
}
```

**Benefits:**
- ✅ 99%+ cache hit rate for read-heavy workloads
- ✅ Reduced GEE API costs
- ✅ Near-instant responses for cached data

---

### 2.3 GEE Batch Optimization

**Current Problem:** Manual download from Google Drive → time-consuming, error-prone.

**Proposed Solution:**

```r
# Direct GEE API → Cloud Storage integration
library(rgee)

ee_Initialize()

# Export directly to Google Cloud Storage
export_batch_to_gcs <- function(region, date_range, output_bucket) {
  collection <- ee$ImageCollection("COPERNICUS/S2_SR")$
    filterDate(date_range$start, date_range$end)$
    filterBounds(region)

  export <- ee$batch$Export$image$toCloudStorage({
    "image": collection$median(),
    "description": paste0("sentinel2_", format(Sys.Date(), "%Y%m%d")),
    "bucket": output_bucket,
    "fileNamePrefix": paste0("sentinel2_", format(Sys.Date(), "%Y%m%d")),
    "scale": 10,  # 10m resolution
    "region": region$bounds()
  })

  export$start()
}

# Trigger and monitor
export_batch_to_gcs(
  region = ikn_geometry,
  date_range = list(start = "2025-01-01", end = "2026-12-31"),
  output_bucket = "revorest-satellite-data"
)

# Stream to R: Process while downloading
# Latency: Hours → Minutes
```

**Benefits:**
- ✅ No manual download steps
- ✅ Parallel exports for multiple regions
- ✅ Automatic retry on failure
- ✅ Streaming processing (overlap download + analysis)

---

## 📊 Priority 3: Data Quality Pipeline

### 3.1 Automated QC/QA

**Problem:** No automatic detection of data quality issues (clouds, sensor noise, outliers).

**Proposed Solution:**

```r
# Comprehensive QC/QA function
detect_anomalies <- function(hex_data) {
  list(
    # NDVI outliers
    ndvi_outliers = case_when(
      hex_data$ndvi_mean > 0.95 ~ "TOO_HIGH",
      hex_data$ndvi_mean < 0.2 ~ "TOO_LOW",
      TRUE ~ "OK"
    ),

    # Radar sensor noise
    radar_spikes = ifelse(
      hex_data$radar_vh > 0 | hex_data$radar_vh < -30,
      "FLAG",
      "OK"
    ),

    # Cloud contamination
    cloud_coverage = ifelse(
      hex_data$cloud_percent > 30,
      "MASK",
      "OK"
    ),

    # Temporal break detection
    temporal_break = ifelse(
      abs(hex_data$ndvi - hex_data$ndvi_prev) > 0.3,
      "BREAK",
      "OK"
    ),

    # Missing data
    missing_data = ifelse(
      is.na(hex_data$ndvi_mean) | is.na(hex_data$radar_vh),
      "MISSING",
      "OK"
    )
  )
}

# Apply QC flags
grid_res12_qc <- grid_res12 %>%
  mutate(qc_flags = detect_anomalies(.)) %>%
  filter(qc_flags$cloud_coverage != "MASK")  # Exclude cloudy pixels
```

**Benefits:**
- ✅ Automatic data quality assessment
- ✅ Flag suspicious data for manual review
- ✅ Reduce false positives from noise

---

### 3.2 Double-Counting Detection (Advanced)

**Problem:** Carbon credits might overlap with existing registries → risk of "carbon laundering".

**Proposed Solution:**

```r
# Query external registries
check_double_counting <- function(h3_index) {
  # Verra Registry API
  verra_overlaps <- query_verra_api(h3_index)

  # Gold Standard Registry
  gold_standard_overlaps <- query_gs_api(h3_index)

  # ICVCM Database
  icvcm_overlaps <- query_icvcm(h3_index)

  # Flag overlaps
  if (any(verra_overlaps, gold_standard_overlaps, icvcm_overlaps)) {
    return(list(
      double_counting_risk = "HIGH",
      conflicting_registries = c(
        ifelse(verra_overlaps, "Verra", NA),
        ifelse(gold_standard_overlaps, "Gold Standard", NA),
        ifelse(icvcm_overlaps, "ICVCM", NA)
      )
    ))
  } else {
    return(list(double_counting_risk = "LOW"))
  }
}
```

**Implementation Note:**
- Requires API access to Verra, Gold Standard, ICVCM
- Spatial queries (PostGIS) for overlap detection
- Pre-compute registry boundaries for faster lookups

**Benefits:**
- ✅ Prevent carbon laundering
- ✅ Ensure additionalality of credits
- ✅ Build trust with registries

---

### 3.3 Uncertainty Quantification

**Problem:** Biomass estimates have no uncertainty bounds → difficult for risk assessment.

**Proposed Solution:**

```r
# Monte Carlo simulation for error propagation
monte_carlo_uncertainty <- function(biomass_mean, ndvi_sd, radar_sd, n_sim = 1000) {
  # Propagate uncertainty through parameters
  ndvi_samples <- rnorm(n_sim, biomass_mean / 12, ndvi_sd)
  radar_samples <- rnorm(n_sim, biomass_mean / 10, radar_sd)

  # Simulate biomass with uncertainty
  biomass_samples <- ndvi_samples * 12 * 3.67  # Simplified model

  # Calculate confidence intervals
  ci_95 <- quantile(biomass_samples, c(0.025, 0.975))
  sd_final <- sd(biomass_samples)

  return(list(
    biomass_mean = biomass_mean,
    biomass_sd = sd_final,
    ci_95_lower = ci_95[1],
    ci_95_upper = ci_95[2],
    relative_uncertainty = sd_final / biomass_mean
  ))
}

# Apply to each scanner unit
grid_res12_uncertainty <- grid_res12 %>%
  rowwise() %>%
  mutate(
    uncertainty = list(monte_carlo_uncertainty(
      biomass_res12_co2e,
      ndvi_sd,
      radar_vh_sd
    ))
  ) %>%
  unnest(uncertainty)

# Example output:
# biomass_mean: 150 tCO2e ± 15 tCO2e (10%)
```

**Benefits:**
- ✅ Quantified risk assessment
- ✅ Confidence intervals for reporting
- ✅ Scientific rigor for credits

---

## 🎨 Priority 4: Dashboard & UX

### 4.1 Deck.gl Implementation Plan

**Frontend (Next.js + Deck.gl):**

```javascript
import { H3HexagonLayer } from 'deck.gl';

// 3D Hexagon Layer configuration
const HexagonLayer = new H3HexagonLayer({
  id: 'h3-hexagons',
  data: scannerUnits,

  // Hexagon properties
  getHexagon: d => d.h3_index,

  // 3D elevation based on biomass
  getElevation: d => d.biomass_res12_co2e / 10,

  // Color based on state
  getFillColor: d =>
    d.state === 'VERIFIED'   ? [0, 255, 0]   :    // Green
    d.state === 'MONITORED' ? [255, 165, 0] :    // Orange
    [255, 0, 0],                                    // Red (EXPLORED)

  // Styling
  elevationScale: 20,
  extruded: true,
  pickable: true,
  autoHighlight: true,

  // Material properties
  material: {
    ambient: 0.6,
    diffuse: 0.6,
    shininess: 0.5
  }
});

// 45-degree tilt for "living" forest view
const viewState = {
  latitude: -0.5,
  longitude: 116.5,
  zoom: 12,
  pitch: 45,  // 45-degree tilt
  bearing: 0
};
```

**Benefits:**
- ✅ GPU-accelerated rendering (millions of hexagons)
- ✅ Interactive 3D visualization
- ✅ 60 FPS even with large datasets

---

### 4.2 Time-Series Explorer

**Interactive Timeline:**

```javascript
// Timeline component
const TimeSeriesExplorer = () => {
  const [timeRange, setTimeRange] = useState([2025, 2026]);

  return (
    <div className="time-series-panel">
      <Slider
        min={2020}
        max={2030}
        value={timeRange}
        onChange={setTimeRange}
      />

      <PlaybackControls
        onPlay={() => startAnimation()}
        onPause={() => pauseAnimation()}
        speedOptions={['1x', '2x', '5x']}
      />

      <HexagonLayer
        data={scannerUnits.filter(d =>
          d.year >= timeRange[0] && d.year <= timeRange[1]
        )}
      />
    </div>
  );
};
```

**Features:**
- ✅ Animate forest recovery/regrowth over time
- ✅ Play/pause with variable speed
- ✅ Highlight changes between timeframes
- ✅ Export time-series as GIF/Video

---

### 4.3 Evidence Panel

**Per-Hexagon Details:**

```javascript
const EvidencePanel = ({ hexagon }) => (
  <div className="evidence-panel">
    <h3>Hexagon {hexagon.h3_index}</h3>

    {/* Sentinel Data History */}
    <LineChart
      data={hexagon.sentinel_history}
      x="date"
      y={[
        { key: 'ndvi', color: 'green' },
        { key: 'radar_vh', color: 'blue' }
      ]}
    />

    {/* Change Detection */}
    <AnomalyTimeline
      events={hexagon.anomalies}  // Fire, logging, etc.
    />

    {/* Raw Data Download */}
    <Button onClick={() => downloadCSV(hexagon)}>
      Download Data (CSV)
    </Button>

    {/* Uncertainty Visualization */}
    <ErrorBar
      value={hexagon.biomass}
      error={hexagon.biomass_sd}
    />
  </div>
);
```

**Benefits:**
- ✅ Complete transparency of evidence
- ✅ Raw data access for verification
- ✅ Visual anomaly detection

---

## 🔗 Priority 5: Integration

### 5.1 Blockchain Ledger (Token on-Chain)

**Architecture:**

```
┌─────────────────┐
│  Revorest-Ray  │  ← d-MRV Engine (R)
└────────┬────────┘
         │
         ├──> Smart Contract (Verification)
         │     - verifyToken(h3Index, biomss, proof)
         │
         ├──> Token Minting (VERIFIED tokens only)
         │     - mintCarbonCredit(h3Index, amount, metadata)
         │
         └──> Polygon/Base Chain
```

**Smart Contract Example (Solidity):**

```solidity
// SPDX-License-Identifier: MIT
pragma solidity ^0.8.0;

import "@openzeppelin/contracts/token/ERC721/ERC721.sol";
import "@openzeppelin/contracts/access/Ownable.sol";

contract RevorestCarbon is ERC721, Ownable {
    struct TokenMetadata {
        uint256 biomassCO2e;
        uint256 verifiedAt;
        string h3Index;
        string[] evidenceHashes;  // IPFS hashes of satellite data
    }

    mapping(uint256 => TokenMetadata) public tokenMetadata;

    // Only mint VERIFIED tokens (integrity >= 90%)
    function mintCarbonCredit(
        uint256 tokenId,
        string memory h3Index,
        uint256 biomassCO2e,
        string[] memory evidenceHashes
    ) public onlyOwner {
        require(biomassCO2e > 0, "Invalid biomass");

        _mint(msg.sender, tokenId);
        tokenMetadata[tokenId] = TokenMetadata({
            biomassCO2e: biomassCO2e,
            verifiedAt: block.timestamp,
            h3Index: h3Index,
            evidenceHashes: evidenceHashes
        });
    }

    // View function for frontend
    function getTokenMetadata(uint256 tokenId)
        public view returns (TokenMetadata memory)
    {
        return tokenMetadata[tokenId];
    }
}
```

**Integration Flow:**

```r
# R: Trigger token minting after verification
mint_verified_token <- function(h3_parent, biomass, integrity) {
  if (integrity >= 90) {
    # Prepare evidence hashes (IPFS)
    evidence_hashes <- upload_evidence_to_ipfs(h3_parent)

    # Call smart contract
    contract_call <- ethers::call_contract(
      contract_address = "0x...",
      function = "mintCarbonCredit",
      params = list(
        tokenId = h3_to_token_id(h3_parent),
        h3Index = h3_parent,
        biomassCO2e = biomass,
        evidenceHashes = evidence_hashes
      )
    )

    return(contract_call)
  }
}
```

**Benefits:**
- ✅ Immutable on-chain verification
- ✅ Transparent ownership tracking
- ✅ Automated token minting for verified units

---

### 5.2 API Layer (Go Backend)

**REST API Structure:**

```go
// main.go
package main

import (
    "github.com/gin-gonic/gin"
    "github.com/redis/go-redis/v9"
)

type HexagonResponse struct {
    H3Index      string    `json:"h3_index"`
    Biomass      float64   `json:"biomass_co2e"`
    State        string    `json:"state"`           // VERIFIED/MONITORED/EXPLORED
    Integrity    float64   `json:"integrity"`
    Uncertainty  float64   `json:"uncertainty"`
    EvidenceURL  string    `json:"evidence_url"`
    History     []DataPoint `json:"history"`
}

func main() {
    r := gin.Default()

    // API routes
    r.GET("/api/hexagon/:h3", getHexagon)
    r.GET("/api/token/:token", getToken)
    r.POST("/api/calculate", calculateArea)
    r.POST("/api/cache/invalidate", invalidateCache)

    r.Run(":8080")
}

// Get hexagon data with caching
func getHexagon(c *gin.Context) {
    h3 := c.Param("h3")

    // Check Redis cache
    cached, err := redis.Get("hexagon:" + h3)
    if err == nil {
        c.JSON(200, cached)
        return
    }

    // Cache miss - query PostGIS
    data, err := postGIS.QueryHexagon(h3)
    if err != nil {
        c.JSON(404, gin.H{"error": "Hexagon not found"})
        return
    }

    // Cache for 14 days
    redis.Set("hexagon:"+h3, data, 14*24*time.Hour)
    c.JSON(200, data)
}

// Calculate d-MRV on-demand
func calculateArea(c *gin.Context) {
    var req struct {
        H3Parent string `json:"h3_parent" binding:"required"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(400, gin.H{"error": err.Error()})
        return
    }

    // Call R engine via HTTP
    result, err := http.Post(
        "http://localhost:8081/calculate",
        "application/json",
        bytes.NewBuffer(body),
    )

    // Invalidate cache for affected hexagons
    redis.DEL("hexagon:*" + req.H3Parent)

    c.JSON(200, result)
}
```

**Benefits:**
- ✅ High-performance API
- ✅ Redis caching for fast responses
- ✅ Clean separation (Go = plumbing, R = science)

---

### 5.3 Webhook System

**Alert System:**

```r
# R: Trigger alerts on specific conditions
send_alert <- function(h3_parent, alert_type, severity) {
  message <- glue::glue(
    "Alert: {alert_type}\n",
    "H3 Index: {h3_parent}\n",
    "Severity: {severity}\n",
    "Time: {Sys.time()}"
  )

  # Telegram alert
  telegram::send_message(
    chat_id = Sys.getenv("ALERT_CHAT_ID"),
    text = message
  )

  # Email alert
  mailR::send.mail(
    from = "revorest-alerts@revorest.io",
    to = Sys.getenv("ALERT_EMAIL"),
    subject = glue::glue("[{severity}] Revorest Alert: {alert_type}"),
    body = message
  )
}

# Automatic alert triggers
detect_critical_issues <- function(grid_res10) {
  grid_res10 %>%
    filter(integrity_score < 60) %>%
    rowwise() %>%
    do(send_alert(h3_index_res10, "Low Integrity", "CRITICAL"))

  grid_res10 %>%
    filter(integrity_score < 90 & integrity_score >= 60) %>%
    rowwise() %>%
    do(send_alert(h3_index_res10, "Needs Monitoring", "WARNING"))
}
```

**Benefits:**
- ✅ Proactive issue detection
- ✅ Immediate notification to project managers
- ✅ Auto-trigger manual review process

---

## 📈 Metrics to Track

| Metric | Current | Target | Priority |
|---------|----------|---------|----------|
| Processing Time (13K units) | ~30 min | <5 min | P2 |
| Classification Accuracy (vs field) | TBD | >85% | P1 |
| Dashboard FPS (millions of hexagons) | TBD | 30 FPS | P4 |
| API Latency (cached) | TBD | <200 ms | P5 |
| API Latency (uncached) | TBD | <50 ms | P5 |
| Cache Hit Rate | 0% | >70% | P2 |
| Uncertainty Quantification | No | Yes (±10-15%) | P3 |

---

## 🚨 Quick Wins (1-2 Days)

1. ✅ **Add Seasonal NDVI Baseline** (`03_process_dmrv_logic.R`)
   - Implement rolling window mean/std
   - Update classification thresholds dynamically

2. ✅ **Implement QC/QA Flags**
   - Add `detect_anomalies()` function
   - Filter out noisy/cloudy pixels

3. ✅ **Create Error Propagation**
   - Implement Monte Carlo simulation
   - Add uncertainty bounds to output

4. ✅ **Setup Redis Cache Prototype**
   - Install Redis locally
   - Implement basic cache functions in Go

---

## 🎯 Recommended Implementation Order

### Week 1: Scientific Enhancement
- [ ] Implement Chave equation with proper parameters
- [ ] Add seasonal baseline handling
- [ ] Create validation layer framework
- [ ] Implement QC/QA flags

### Week 2: Engineering
- [ ] Setup parallel processing with `furrr`
- [ ] Install and configure Redis
- [ ] Implement basic caching layer (Go)
- [ ] Optimize GEE batch exports

### Week 3: Backend & API
- [ ] Build R microservice (Plumber API)
- [ ] Implement Go backend (Gin framework)
- [ ] Setup PostGIS with H3 index
- [ ] Create REST API endpoints

### Week 4+: Dashboard & Integration
- [ ] Setup Next.js project with Deck.gl
- [ ] Implement 3D hexagon visualization
- [ ] Add evidence panel and time-series explorer
- [ ] Smart contract integration (blockchain)

---

## 📝 Notes

- **R vs Go Hybrid Approach:**
  - Keep R for scientific calculations (validated libraries)
  - Use Go for API, caching, and spatial queries
  - Communicate via HTTP (R as microservice)

- **Performance Considerations:**
  - R processing ~30 min → <5 min with parallelization
  - API latency ~50 ms (cached) → ~10 ms with Redis
  - Dashboard 30 FPS target with GPU acceleration (Deck.gl)

- **Scientific Rigor:**
  - All models grounded in peer-reviewed research
  - Ground truthing essential for validation
  - Uncertainty quantification required for credits

---

**Last Updated:** 2026-03-06
**Author:** Revorest Team
**Status:** Proposal - Awaiting Implementation
