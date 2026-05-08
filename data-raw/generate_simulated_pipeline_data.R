# Generate simulated pipeline-ready case data in API v1 and/or API v2 formats.
#
# Usage from R:
# source("data-raw/generate_simulated_pipeline_data.R")
# generate_simulated_pipeline_data(
#   output_dir = "tests/testthat/data",
#   diseases = c("COVID-19", "Influenza"),
#   states = c("CA", "NY", "TX"),
#   reference_date_start = "2024-10-01",
#   reference_date_end = "2024-11-25",
#   report_dates = c("2024-11-26", "2024-11-27"),
#   seed = 123,
#   output_mode = "both"
# )
#
# CLI usage:
# Rscript data-raw/generate_simulated_pipeline_data.R \
#   --output_dir=tests/testthat/data \
#   --diseases=COVID-19,Influenza \
#   --states=CA,NY,TX \
#   --reference_date_start=2024-10-01 \
#   --reference_date_end=2024-11-25 \
#   --report_dates=2024-11-26,2024-11-27 \
#   --seed=123 \
#   --output_mode=both

assert <- function(ok, message) {
  if (!isTRUE(ok)) {
    stop(message, call. = FALSE)
  }
}

parse_date_vec <- function(x, field_name) {
  out <- as.Date(x)
  assert(!any(is.na(out)), paste0("Invalid date(s) in ", field_name))
  out
}

write_parquet_duckdb <- function(df, path) {
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con), add = TRUE)

  duckdb::duckdb_register(con, "df", df)
  query <- paste0(
    "COPY (SELECT * FROM df) TO '",
    path,
    "' (FORMAT PARQUET, CODEC 'zstd')"
  )
  DBI::dbExecute(con, query)

  invisible(path)
}

sanitize_id_piece <- function(x) {
  gsub("[^A-Za-z0-9_-]", "_", x)
}

build_task_id <- function(state, disease, report_date) {
  ts <- format(Sys.time(), "%Y%m%d%H%M%S")
  paste(
    "sim",
    sanitize_id_piece(state),
    sanitize_id_piece(disease),
    gsub("-", "", as.character(report_date)),
    ts,
    sep = "_"
  )
}

build_default_low_case_thresholds <- function(diseases, default_threshold = 10L) {
  out <- as.list(rep.int(as.integer(default_threshold), length(diseases)))
  names(out) <- diseases
  out
}

build_task_config <- function(
  job_id,
  task_id,
  disease,
  geo_value,
  geo_type,
  report_date,
  production_date,
  min_reference_date,
  max_reference_date,
  model,
  config_version,
  quantile_width,
  low_case_count_thresholds,
  data_path,
  generation_interval_path,
  delay_interval_path,
  right_truncation_path,
  priors,
  sampler_opts,
  seed,
  horizon,
  output_container,
  facility_active_proportion,
  exclusions_path = NULL
) {
  list(
    job_id = job_id,
    task_id = task_id,
    min_reference_date = as.character(min_reference_date),
    max_reference_date = as.character(max_reference_date),
    report_date = as.character(report_date),
    production_date = as.character(production_date),
    disease = disease,
    low_case_count_thresholds = low_case_count_thresholds,
    geo_value = geo_value,
    geo_type = geo_type,
    seed = as.integer(seed),
    horizon = as.integer(horizon),
    model = model,
    config_version = config_version,
    quantile_width = quantile_width,
    data = list(
      path = data_path,
      blob_storage_container = NULL
    ),
    priors = priors,
    parameters = list(
      as_of_date = as.character(report_date),
      generation_interval = list(
        path = generation_interval_path,
        blob_storage_container = NULL
      ),
      delay_interval = list(
        path = delay_interval_path,
        blob_storage_container = NULL
      ),
      right_truncation = list(
        path = right_truncation_path,
        blob_storage_container = NULL
      )
    ),
    sampler_opts = sampler_opts,
    exclusions = list(
      path = exclusions_path,
      blob_storage_container = NULL
    ),
    output_container = output_container,
    facility_active_proportion = facility_active_proportion
  )
}

write_simulated_configs <- function(
  output_dir,
  job_id,
  diseases,
  states,
  report_dates,
  data_path,
  generation_interval_path,
  delay_interval_path,
  right_truncation_path,
  priors,
  sampler_opts,
  seed,
  horizon,
  min_reference_date,
  max_reference_date,
  production_date,
  output_container,
  facility_active_proportion,
  model,
  config_version,
  quantile_width,
  low_case_count_thresholds,
  geo_type,
  exclusions_path
) {
  config_root <- file.path(output_dir, "configs", job_id)
  if (!dir.exists(config_root)) {
    dir.create(config_root, recursive = TRUE)
  }

  written <- character(0)
  for (i in seq_along(report_dates)) {
    report_date <- report_dates[i]
    for (disease in diseases) {
      for (state in states) {
        task_id <- build_task_id(state, disease, report_date)
        cfg <- build_task_config(
          job_id = job_id,
          task_id = task_id,
          disease = disease,
          geo_value = state,
          geo_type = geo_type,
          report_date = report_date,
          production_date = production_date,
          min_reference_date = min_reference_date,
          max_reference_date = max_reference_date,
          model = model,
          config_version = config_version,
          quantile_width = quantile_width,
          low_case_count_thresholds = low_case_count_thresholds,
          data_path = data_path,
          generation_interval_path = generation_interval_path,
          delay_interval_path = delay_interval_path,
          right_truncation_path = right_truncation_path,
          priors = priors,
          sampler_opts = sampler_opts,
          seed = seed,
          horizon = horizon,
          output_container = output_container,
          facility_active_proportion = facility_active_proportion,
          exclusions_path = exclusions_path
        )

        cfg_path <- file.path(config_root, paste0(task_id, ".json"))
        jsonlite::write_json(
          cfg,
          cfg_path,
          pretty = TRUE,
          auto_unbox = TRUE,
          null = "null"
        )
        written <- c(written, cfg_path)
      }
    }
  }

  list(config_dir = config_root, config_files = written)
}

simulate_incidence_signal <- function(n, baseline, weekly_amp, noise_sd) {
  # Weekly pattern over index, then log-normal noise around the baseline signal.
  weekly <- 1 + weekly_amp * sin((2 * pi / 7) * seq_len(n))
  latent <- pmax(0.1, baseline * weekly)
  noisy <- latent * exp(stats::rnorm(n, mean = 0, sd = noise_sd))
  pmax(0, round(noisy))
}

expand_state_disease_dates <- function(states, diseases, reference_dates, report_dates) {
  out <- expand.grid(
    geo_value = states,
    disease = diseases,
    reference_date = reference_dates,
    report_date = report_dates,
    stringsAsFactors = FALSE
  )
  out <- out[out$report_date >= out$reference_date, , drop = FALSE]
  rownames(out) <- NULL
  out
}

simulate_api_v1_data <- function(
  states,
  diseases,
  reference_dates,
  report_dates,
  baseline,
  weekly_amp,
  noise_sd,
  metric_name
) {
  grid <- expand_state_disease_dates(states, diseases, reference_dates, report_dates)

  state_effect <- setNames(seq_along(states) * 2, states)
  disease_effect <- setNames(seq_along(diseases) * 3, diseases)

  lag_days <- as.integer(grid$report_date - grid$reference_date)
  completeness <- pmin(1, 0.6 + 0.03 * lag_days)

  signal <- baseline +
    unname(state_effect[grid$geo_value]) +
    unname(disease_effect[grid$disease])

  raw_counts <- simulate_incidence_signal(
    n = nrow(grid),
    baseline = signal,
    weekly_amp = weekly_amp,
    noise_sd = noise_sd
  )

  grid$value <- as.integer(round(raw_counts * completeness))
  grid$metric <- metric_name

  grid[, c(
    "value",
    "geo_value",
    "disease",
    "metric",
    "reference_date",
    "report_date"
  )]
}

simulate_api_v2_data <- function(
  states,
  diseases,
  reference_dates,
  report_dates,
  facilities_per_state,
  baseline,
  weekly_amp,
  noise_sd,
  metric_name
) {
  facility_map <- do.call(
    rbind,
    lapply(states, function(st) {
      data.frame(
        geo_value = st,
        facility = paste0(st, "_facility_", seq_len(facilities_per_state)),
        stringsAsFactors = FALSE
      )
    })
  )

  # Facility-level active-day propensity controls any_visits_this_day frequency,
  # which enables facility_active_proportion filtering behavior tests.
  facility_map$active_propensity <- stats::runif(
    n = nrow(facility_map),
    min = 0.35,
    max = 1.0
  )

  base_grid <- expand_state_disease_dates(states, diseases, reference_dates, report_dates)

  grid <- merge(base_grid, facility_map, by = "geo_value", all.x = TRUE, sort = FALSE)

  # Keep reproducible ordering after merge.
  grid <- grid[order(grid$geo_value, grid$facility, grid$disease, grid$reference_date, grid$report_date), ]
  rownames(grid) <- NULL

  state_effect <- setNames(seq_along(states) * 2, states)
  disease_effect <- setNames(seq_along(diseases) * 3, diseases)
  lag_days <- as.integer(grid$report_date - grid$reference_date)
  completeness <- pmin(1, 0.55 + 0.035 * lag_days)

  active_prob <- pmax(0, pmin(1, grid$active_propensity))
  any_visits <- stats::runif(nrow(grid)) < active_prob

  signal <- baseline +
    unname(state_effect[grid$geo_value]) +
    unname(disease_effect[grid$disease])

  counts <- simulate_incidence_signal(
    n = nrow(grid),
    baseline = signal,
    weekly_amp = weekly_amp,
    noise_sd = noise_sd
  )

  # If no informative visits for the day, set value to 0.
  grid$value <- as.integer(round(counts * completeness * as.numeric(any_visits)))
  grid$metric <- metric_name
  grid$any_visits_this_day <- as.logical(any_visits)

  grid[, c(
    "value",
    "geo_value",
    "disease",
    "metric",
    "reference_date",
    "report_date",
    "facility",
    "any_visits_this_day"
  )]
}

#' Generate simulated pipeline-ready data
#'
#' @param output_dir Character. Directory where parquet file(s) are written.
#' @param diseases Character vector. One or more diseases to include.
#' @param states Character vector. One or more geographies to include.
#' @param reference_date_start Character/Date. Inclusive start date.
#' @param reference_date_end Character/Date. Inclusive end date.
#' @param report_dates Character/Date vector. One or more report dates.
#' @param seed Integer. RNG seed for deterministic outputs.
#' @param metric_name Character. Usually "count_ed_visits".
#' @param apiv2_facilities_per_state Integer. Number of facilities/state.
#' @param baseline Numeric baseline incidence level.
#' @param weekly_amp Numeric weekly seasonality amplitude.
#' @param noise_sd Numeric log-normal noise scale.
#' @param output_mode One of "v1", "v2", "both".
#' @param generate_config Logical. If TRUE, write one config JSON per
#'   disease/state/report_date combination.
#' @param config_api_mode Character. Which simulated dataset path to put in
#'   generated configs: "v1" or "v2".
#' @param config_job_id Character. Optional job id for generated configs.
#' @param config_generation_interval_path Character. Path used in generated
#'   config for parameters.generation_interval.path.
#' @param config_delay_interval_path Character/NULL. Path used in generated
#'   config for parameters.delay_interval.path.
#' @param config_right_truncation_path Character/NULL. Path used in generated
#'   config for parameters.right_truncation.path.
#' @param config_geo_type Character. geo_type field in generated config.
#' @param config_model Character. model field in generated config.
#' @param config_version Character. config_version field in generated config.
#' @param config_quantile_width Numeric vector. quantile_width in config.
#' @param config_output_container Character/NULL. output_container in config.
#' @param config_exclusions_path Character/NULL. exclusions.path in config.
#' @param config_production_date Character/Date/NULL. production_date in config.
#' @param config_low_case_default Integer. default threshold for each disease.
#' @param config_priors List. priors block for generated config.
#' @param config_sampler_opts List. sampler_opts block for generated config.
#' @param config_facility_active_proportion Numeric in [0,1].
#'
#' @return Named list of written file paths.
generate_simulated_pipeline_data <- function(
  output_dir,
  diseases = c("COVID-19"),
  states = c("CA", "NY", "TX"),
  reference_date_start,
  reference_date_end,
  report_dates,
  seed = 123,
  metric_name = "count_ed_visits",
  apiv2_facilities_per_state = 8,
  baseline = 15,
  weekly_amp = 0.2,
  noise_sd = 0.25,
  output_mode = c("both", "v1", "v2"),
  generate_config = FALSE,
  config_api_mode = c("v1", "v2"),
  config_job_id = NULL,
  config_generation_interval_path = "test_parameters.parquet",
  config_delay_interval_path = NULL,
  config_right_truncation_path = NULL,
  config_geo_type = "state",
  config_model = "EpiNow2",
  config_version = "1.0",
  config_quantile_width = c(0.5, 0.95),
  config_output_container = NULL,
  config_exclusions_path = NULL,
  config_production_date = NULL,
  config_low_case_default = 10L,
  config_priors = list(
    rt = list(mean = 1.0, sd = 0.2),
    gp = list(alpha_sd = 0.01)
  ),
  config_sampler_opts = list(
    cores = 1,
    chains = 1,
    iter_warmup = 50,
    iter_sampling = 50,
    adapt_delta = 0.99,
    max_treedepth = 12
  ),
  config_facility_active_proportion = 0.94
) {
  output_mode <- match.arg(output_mode)
  config_api_mode <- match.arg(config_api_mode)

  assert(length(output_dir) == 1 && nzchar(output_dir), "output_dir must be a non-empty path")
  assert(length(diseases) >= 1, "diseases must contain at least one value")
  assert(all(!is.na(diseases) & nzchar(trimws(diseases))),
    "diseases must contain non-empty strings")
  diseases <- as.character(trimws(diseases))
  assert(length(states) >= 1, "states must contain at least one value")
  assert(length(metric_name) == 1 && nzchar(metric_name), "metric_name must be a non-empty string")
  assert(length(seed) == 1 && !is.na(seed), "seed must be a single non-NA value")
  assert(length(apiv2_facilities_per_state) == 1 && apiv2_facilities_per_state >= 1,
    "apiv2_facilities_per_state must be >= 1")
  assert(length(baseline) == 1 && baseline > 0, "baseline must be > 0")
  assert(length(weekly_amp) == 1 && weekly_amp >= 0, "weekly_amp must be >= 0")
  assert(length(noise_sd) == 1 && noise_sd >= 0, "noise_sd must be >= 0")
  assert(is.logical(generate_config) && length(generate_config) == 1,
    "generate_config must be TRUE/FALSE")
  assert(length(config_generation_interval_path) == 1 && nzchar(config_generation_interval_path),
    "config_generation_interval_path must be a non-empty string")
  assert(length(config_geo_type) == 1 && nzchar(config_geo_type),
    "config_geo_type must be a non-empty string")
  assert(length(config_model) == 1 && nzchar(config_model),
    "config_model must be a non-empty string")
  assert(length(config_version) == 1 && nzchar(config_version),
    "config_version must be a non-empty string")
  assert(is.numeric(config_quantile_width) && length(config_quantile_width) >= 1,
    "config_quantile_width must be numeric with at least one value")
  assert(length(config_low_case_default) == 1 && !is.na(config_low_case_default),
    "config_low_case_default must be a single integer-like value")
  assert(length(config_facility_active_proportion) == 1 &&
      is.numeric(config_facility_active_proportion) &&
      config_facility_active_proportion >= 0 &&
      config_facility_active_proportion <= 1,
    "config_facility_active_proportion must be between 0 and 1")
  assert(is.list(config_priors), "config_priors must be a list")
  assert(is.list(config_sampler_opts), "config_sampler_opts must be a list")

  reference_date_start <- parse_date_vec(reference_date_start, "reference_date_start")
  reference_date_end <- parse_date_vec(reference_date_end, "reference_date_end")
  assert(reference_date_start <= reference_date_end,
    "reference_date_start must be <= reference_date_end")

  report_dates <- parse_date_vec(report_dates, "report_dates")

  reference_dates <- seq.Date(
    from = reference_date_start,
    to = reference_date_end,
    by = "day"
  )

  assert(all(report_dates >= max(reference_dates)),
    "All report_dates must be >= max reference_date")

  if (!dir.exists(output_dir)) {
    dir.create(output_dir, recursive = TRUE)
  }

  if (is.null(config_job_id)) {
    config_job_id <- paste0("simulated-", format(Sys.time(), "%Y%m%d-%H%M%S"))
  }
  assert(length(config_job_id) == 1 && nzchar(config_job_id),
    "config_job_id must be a non-empty string")

  if (is.null(config_production_date)) {
    config_production_date <- max(report_dates)
  }
  config_production_date <- parse_date_vec(config_production_date, "config_production_date")

  low_case_count_thresholds <- build_default_low_case_thresholds(
    diseases = unique(diseases),
    default_threshold = as.integer(config_low_case_default)
  )

  set.seed(as.integer(seed))

  out_paths <- list()

  if (output_mode %in% c("v1", "both")) {
    v1 <- simulate_api_v1_data(
      states = states,
      diseases = diseases,
      reference_dates = reference_dates,
      report_dates = report_dates,
      baseline = baseline,
      weekly_amp = weekly_amp,
      noise_sd = noise_sd,
      metric_name = metric_name
    )
    v1_path <- file.path(output_dir, "simulated_apiv1.parquet")
    write_parquet_duckdb(v1, v1_path)
    out_paths$apiv1 <- v1_path
  }

  if (output_mode %in% c("v2", "both")) {
    v2 <- simulate_api_v2_data(
      states = states,
      diseases = diseases,
      reference_dates = reference_dates,
      report_dates = report_dates,
      facilities_per_state = as.integer(apiv2_facilities_per_state),
      baseline = baseline,
      weekly_amp = weekly_amp,
      noise_sd = noise_sd,
      metric_name = metric_name
    )
    v2_path <- file.path(output_dir, "simulated_apiv2.parquet")
    write_parquet_duckdb(v2, v2_path)
    out_paths$apiv2 <- v2_path
  }

  if (isTRUE(generate_config)) {
    if (config_api_mode == "v1") {
      assert(!is.null(out_paths$apiv1),
        "config_api_mode='v1' requires output_mode to include 'v1'")
      data_path_for_config <- basename(out_paths$apiv1)
    } else {
      assert(!is.null(out_paths$apiv2),
        "config_api_mode='v2' requires output_mode to include 'v2'")
      data_path_for_config <- basename(out_paths$apiv2)
    }

    cfg_out <- write_simulated_configs(
      output_dir = output_dir,
      job_id = config_job_id,
      diseases = unique(diseases),
      states = unique(states),
      report_dates = sort(unique(report_dates)),
      data_path = data_path_for_config,
      generation_interval_path = config_generation_interval_path,
      delay_interval_path = config_delay_interval_path,
      right_truncation_path = config_right_truncation_path,
      priors = config_priors,
      sampler_opts = config_sampler_opts,
      seed = as.integer(seed),
      horizon = as.integer(14),
      min_reference_date = min(reference_dates),
      max_reference_date = max(reference_dates),
      production_date = config_production_date,
      output_container = config_output_container,
      facility_active_proportion = config_facility_active_proportion,
      model = config_model,
      config_version = config_version,
      quantile_width = config_quantile_width,
      low_case_count_thresholds = low_case_count_thresholds,
      geo_type = config_geo_type,
      exclusions_path = config_exclusions_path
    )

    out_paths$config_dir <- cfg_out$config_dir
    out_paths$config_files <- cfg_out$config_files
  }

  invisible(out_paths)
}

args_full <- commandArgs(trailingOnly = FALSE)
is_direct_script_run <- any(grepl("^--file=", args_full))

if (!interactive() && is_direct_script_run) {
  args <- commandArgs(trailingOnly = TRUE)

  kv <- list()
  if (length(args) > 0) {
    for (a in args) {
      if (startsWith(a, "--") && grepl("=", a, fixed = TRUE)) {
        key <- sub("^--([^=]+)=.*$", "\\1", a)
        value <- sub("^--[^=]+=", "", a)
        kv[[key]] <- value
      }
    }
  }

  required <- c(
    "output_dir",
    "diseases",
    "states",
    "reference_date_start",
    "reference_date_end",
    "report_dates"
  )

  missing <- setdiff(required, names(kv))
  if (length(missing) > 0) {
    stop(
      paste0(
        "Missing required CLI arg(s): ",
        paste(missing, collapse = ", "),
        "\nProvide values as --name=value"
      ),
      call. = FALSE
    )
  }

  seed <- if (!is.null(kv$seed)) as.integer(kv$seed) else 123L
  output_mode <- if (!is.null(kv$output_mode)) kv$output_mode else "both"
  generate_config <- if (!is.null(kv$generate_config)) {
    tolower(kv$generate_config) %in% c("1", "true", "t", "yes", "y")
  } else {
    FALSE
  }
  config_api_mode <- if (!is.null(kv$config_api_mode)) kv$config_api_mode else "v1"
  config_job_id <- if (!is.null(kv$config_job_id)) kv$config_job_id else NULL
  config_generation_interval_path <- if (!is.null(kv$config_generation_interval_path)) {
    kv$config_generation_interval_path
  } else {
    "test_parameters.parquet"
  }
  config_delay_interval_path <- if (!is.null(kv$config_delay_interval_path)) {
    kv$config_delay_interval_path
  } else {
    NULL
  }
  config_right_truncation_path <- if (!is.null(kv$config_right_truncation_path)) {
    kv$config_right_truncation_path
  } else {
    NULL
  }
  config_output_container <- if (!is.null(kv$config_output_container)) {
    kv$config_output_container
  } else {
    NULL
  }
  config_exclusions_path <- if (!is.null(kv$config_exclusions_path)) {
    kv$config_exclusions_path
  } else {
    NULL
  }
  config_production_date <- if (!is.null(kv$config_production_date)) {
    kv$config_production_date
  } else {
    NULL
  }
  facilities <- if (!is.null(kv$apiv2_facilities_per_state)) {
    as.integer(kv$apiv2_facilities_per_state)
  } else {
    8L
  }

  baseline <- if (!is.null(kv$baseline)) as.numeric(kv$baseline) else 15
  weekly_amp <- if (!is.null(kv$weekly_amp)) as.numeric(kv$weekly_amp) else 0.2
  noise_sd <- if (!is.null(kv$noise_sd)) as.numeric(kv$noise_sd) else 0.25
  metric_name <- if (!is.null(kv$metric_name)) kv$metric_name else "count_ed_visits"

  out <- generate_simulated_pipeline_data(
    output_dir = kv$output_dir,
    diseases = trimws(strsplit(kv$diseases, ",", fixed = TRUE)[[1]]),
    states = trimws(strsplit(kv$states, ",", fixed = TRUE)[[1]]),
    reference_date_start = kv$reference_date_start,
    reference_date_end = kv$reference_date_end,
    report_dates = trimws(strsplit(kv$report_dates, ",", fixed = TRUE)[[1]]),
    seed = seed,
    metric_name = metric_name,
    apiv2_facilities_per_state = facilities,
    baseline = baseline,
    weekly_amp = weekly_amp,
    noise_sd = noise_sd,
    output_mode = output_mode,
    generate_config = generate_config,
    config_api_mode = config_api_mode,
    config_job_id = config_job_id,
    config_generation_interval_path = config_generation_interval_path,
    config_delay_interval_path = config_delay_interval_path,
    config_right_truncation_path = config_right_truncation_path,
    config_output_container = config_output_container,
    config_exclusions_path = config_exclusions_path,
    config_production_date = config_production_date
  )

  print(out)
}
