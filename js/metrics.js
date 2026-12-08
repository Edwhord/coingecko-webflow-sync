//add.remove coins from metric panel
document.addEventListener("DOMContentLoaded", () => {
  const slotColors = [
    "var(--main-colours--blue)",
    "var(--main-colours--green)",
    "var(--main-colours--yellow)",
  ];
  const activeCoins = [];

  // ===== MOBILE HANDLE PREVIEW MANAGEMENT =====
  function updateMobileHandlePreviews() {
    const handlePreviews = document.querySelectorAll(".handle_coin-preview");

    handlePreviews.forEach((preview, index) => {
      const slotIndex = index + 1;
      const coin = activeCoins.find((coin) => coin.slot === slotIndex);
      const colorElement = preview.querySelector(".handle_coin-color");
      const iconContainer = preview.querySelector(".handle_coin-icon");
      const iconElement = iconContainer?.querySelector("img"); // Get the img inside the div

      if (coin && coin.image && iconElement) {
        // Populate the preview with coin data
        colorElement.style.background = coin.color;

        // Replace '/large/' with '/small/' in the image URL
        let imageUrl = coin.image;
        if (imageUrl.includes("/large/")) {
          imageUrl = imageUrl.replace("/large/", "/small/");
        }

        iconElement.src = imageUrl;
        iconElement.alt = `${coin.name} logo`;
        iconElement.style.display = "block"; // Show the image
        preview.setAttribute("data-slot", slotIndex);
        console.log(`Populated preview slot ${slotIndex} with:`, imageUrl);

        // Add error handling for image loading
        iconElement.onerror = function () {
          console.error(`Failed to load image for ${coin.name}:`, imageUrl);
          this.style.display = "none";
        };

        iconElement.onload = function () {
          console.log(`Successfully loaded image for ${coin.name}`);
        };
      } else {
        // Clear the preview if no coin in this slot
        colorElement.style.background = "";
        if (iconElement) {
          iconElement.src = "";
          iconElement.alt = "";
          iconElement.style.display = "none"; // Hide just the image
        }
        preview.setAttribute("data-slot", slotIndex);
        console.log(`Cleared preview slot ${slotIndex}`);
      }
    });
  }

  // Load saved metrics from localStorage on page load
  function loadMetricsFromStorage() {
    try {
      const saved = localStorage.getItem("metricCoins");
      if (!saved) return;

      const savedCoins = JSON.parse(saved);

      // Verify coins still exist in DOM before restoring
      savedCoins.forEach((coinData) => {
        const coinExists = document.querySelector(
          `[data-coin-id="${coinData.id}"]`
        );
        if (coinExists) {
          // Use the stored data to add coin to metrics
          addCoinToMetrics(
            coinData.id,
            coinData.name,
            coinData.image,
            coinData.symbol,
            coinData.data
          );
        }
      });
    } catch (e) {
      console.error("Error loading metrics from storage:", e);
    }
  }

  // Save metrics to localStorage
  function saveMetricsToStorage() {
    try {
      const dataToSave = activeCoins.map((coin) => ({
        id: coin.id,
        name: coin.name,
        image: coin.image,
        symbol: coin.symbol,
        data: coin.data,
      }));
      localStorage.setItem("metricCoins", JSON.stringify(dataToSave));
    } catch (e) {
      console.error("Error saving metrics to storage:", e);
    }
  }

  // Metric configuration
  const metricConfig = {
    price: { format: "currency" },
    change24: { format: "percentage" },
    change7d: { format: "percentage" },
    change30d: { format: "percentage" },
    change1y: { format: "percentage" },
    marketcap: { format: "currency" },
    volume: { format: "currency" },
    circulatingsupply: { format: "number" },
    totalsupply: { format: "number" },
    ath: { format: "currency" },
    atl: { format: "currency" },
  };

  // Metric display names
  const metricDisplayNames = {
    price: "Price",
    "price%": "% Price",
    marketcap: "Mrkt Cap",
    "marketcap%": "% Mrkt Cap",
    volume: "Vol",
    "volume%": "% Vol",
  };

  // Empty state elements
  const metricEmptyElement = document.querySelector(".metric_empty");
  const metricGraphEmptyElement = document.querySelector(".metric_graph-empty");
  const metricGraphCanvas = document.querySelector(".metric_graph-canvas");
  const metricDropdown = document.querySelector(".metric_dropdown");

  function updateEmptyStates() {
    const hasCoins = activeCoins.length > 0;

    // Update data panel empty state
    if (metricEmptyElement) {
      if (hasCoins) {
        metricEmptyElement.style.display = "none";
      } else {
        metricEmptyElement.style.display = "flex";
      }
    }

    // Update chart panel empty state
    if (metricGraphEmptyElement && metricGraphCanvas && metricDropdown) {
      if (hasCoins) {
        metricGraphEmptyElement.style.display = "none";
        metricGraphCanvas.style.display = "flex";
        metricDropdown.style.display = "block";
      } else {
        metricGraphEmptyElement.style.display = "flex";
        metricGraphCanvas.style.display = "none";
        metricDropdown.style.display = "none";
      }
    }

    // Hide all metric values when empty
    document.querySelectorAll(".metric_value").forEach((value) => {
      if (!hasCoins) {
        value.style.display = "none";
        value.setAttribute("hidden", "true");
      }
    });
  }

  function addCoinToMetrics(coinId, coinName, coinImage, coinSymbol, coinData) {
    // Check if coin already added
    if (activeCoins.find((coin) => coin.id === coinId)) return;
    if (activeCoins.length >= 3) return;

    // Find first empty slot
    const slotIndex = activeCoins.length + 1;
    const nextSlot = document.querySelector(
      `.coin-label[data-slot="${slotIndex}"]`
    );
    if (!nextSlot) {
      console.error("Slot not found!");
      return;
    }

    const color = slotColors[activeCoins.length];
    activeCoins.push({
      id: coinId,
      name: coinName,
      image: coinImage, // This stores the original image URL
      symbol: coinSymbol,
      color,
      slot: slotIndex,
      data: coinData,
    });

    // Populate the label
    nextSlot.querySelector(".coin-label_colour").style.background = color;

    // Target the img element inside the div wrapper
    const imgElement = nextSlot.querySelector(".coin-label_icon img");
    if (imgElement) {
      const finalImageUrl = coinImage.replace("/large/", "/small/");
      imgElement.src = finalImageUrl;
      imgElement.alt = `${coinName} logo`;
    } else {
      console.error("Image element not found in slot");
    }

    const nameElement = nextSlot.querySelector(".coin-label_name");
    if (nameElement) {
      // Use coin symbol instead of full name
      nameElement.textContent = coinSymbol.toUpperCase(); // BTC, ETH, SOL, etc.
    }

    // Show the label with display
    nextSlot.style.display = "flex";
    nextSlot.removeAttribute("hidden");

    // Display coin metrics
    displayMetrics(coinData, slotIndex);

    // Update empty states
    updateEmptyStates();

    // Update chart
    updateMetricChart(activeCoins);

    // === NEW: Update mobile handle previews ===
    updateMobileHandlePreviews();

    // Save to localStorage
    saveMetricsToStorage();
  }

  function removeCoinFromMetrics(slotIndex) {
    const slot = document.querySelector(
      `.coin-label[data-slot="${slotIndex}"]`
    );
    if (!slot) return;

    // Hide the slot
    slot.style.display = "none";
    slot.setAttribute("hidden", "true");

    // Clear content
    const imgElement = slot.querySelector(".coin-label_icon img");
    if (imgElement) {
      imgElement.src = "";
    }
    slot.querySelector(".coin-label_name").textContent = "";

    // Hide all metric values for this slot
    hideMetricValues(slotIndex);

    // Remove coin data
    const coinIndex = activeCoins.findIndex((coin) => coin.slot === slotIndex);
    if (coinIndex !== -1) {
      activeCoins.splice(coinIndex, 1);
    }

    // Reflow remaining coins into correct slots
    reflowSlots();

    // Update empty states
    updateEmptyStates();

    // Update chart
    updateMetricChart(activeCoins);

    // === NEW: Update mobile handle previews ===
    updateMobileHandlePreviews();

    // Save to localStorage
    saveMetricsToStorage();
  }

  function reflowSlots() {
    // Hide all slots first
    document.querySelectorAll(".coin-label").forEach((label) => {
      label.style.display = "none";
      label.setAttribute("hidden", "true");
    });

    // Hide all metric values
    document.querySelectorAll(".metric_value").forEach((value) => {
      value.style.display = "none";
      value.setAttribute("hidden", "true");
    });

    // Re-populate slots with active coins
    activeCoins.forEach((coin, index) => {
      const newSlot = index + 1;
      const slot = document.querySelector(
        `.coin-label[data-slot="${newSlot}"]`
      );
      if (!slot) return;

      // Reassign color and slot based on new position
      const color = slotColors[index];
      coin.color = color;
      coin.slot = newSlot;
      slot.querySelector(".coin-label_colour").style.background = color;

      // Target img inside div wrapper
      const imgElement = slot.querySelector(".coin-label_icon img");
      if (imgElement) {
        imgElement.src = coin.image.replace("/large/", "/small/");
        imgElement.alt = `${coin.name} logo`;
      }
      // Use coin symbol instead of full name
      slot.querySelector(".coin-label_name").textContent =
        coin.symbol.toUpperCase();
      slot.style.display = "flex";
      slot.removeAttribute("hidden");

      // Display metrics in new slot
      displayMetrics(coin.data, newSlot);
    });

    // === NEW: Update mobile handle previews ===
    updateMobileHandlePreviews();

    // Save to localStorage after reflow
    saveMetricsToStorage();
  }

  // Handle "Add to metrics" button clicks
  document.querySelectorAll(".add-to-metrics-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const id = btn.dataset.coinId;
      const name = btn.dataset.coinName;
      const image = btn.dataset.coinImage;
      const symbol = btn.dataset.coinTicker || id.toUpperCase(); // Get symbol or fallback to ID

      // Extract all metric data from button attributes
      const coinData = {
        price: parseFloat(btn.dataset.price),
        change24: parseFloat(btn.dataset.change24),
        change7d: parseFloat(btn.dataset.change7d),
        change30d: parseFloat(btn.dataset.change30d),
        change1y: parseFloat(btn.dataset.change1y),
        marketcap: parseFloat(btn.dataset.marketcap),
        volume: parseFloat(btn.dataset.volume),
        circulatingsupply: parseFloat(btn.dataset.circulatingsupply),
        totalsupply: parseFloat(btn.dataset.totalsupply),
        ath: parseFloat(btn.dataset.ath),
        atl: parseFloat(btn.dataset.atl),
      };

      addCoinToMetrics(id, name, image, symbol, coinData);
    });
  });

  // Handle "X" remove clicks - attach to each slot dynamically
  document.querySelectorAll(".coin-label").forEach((label) => {
    const removeBtn = label.querySelector(".coin-label_remove");
    if (removeBtn) {
      removeBtn.addEventListener("click", () => {
        const slotNum = parseInt(label.dataset.slot);
        removeCoinFromMetrics(slotNum);
      });
    }
  });

  // Display metrics in the columns
  function displayMetrics(metrics, slotIndex) {
    // Get the slot color for this index
    const slotColor = slotColors[slotIndex - 1];

    Object.keys(metrics).forEach((metricKey) => {
      const column = document.querySelector(
        `.metric_column[data-metric="${metricKey}"]`
      );
      if (!column) return;

      const valueElement = column.querySelector(
        `.metric_value[data-slot="${slotIndex}"]`
      );
      if (!valueElement) return;

      const value = metrics[metricKey];
      const formattedValue = formatMetricValue(
        value,
        metricConfig[metricKey].format
      );

      valueElement.textContent = formattedValue;
      valueElement.style.display = "block";
      valueElement.removeAttribute("hidden");

      // Apply slot color to text
      valueElement.style.color = slotColor;

      // Add positive/negative styling for percentage changes
      if (metricConfig[metricKey].format === "percentage") {
        valueElement.classList.remove("positive", "negative");
        if (value > 0) {
          valueElement.classList.add("positive");
        } else if (value < 0) {
          valueElement.classList.add("negative");
        }
      }
    });
  }

  // Hide all metric values for a slot
  function hideMetricValues(slotIndex) {
    document
      .querySelectorAll(`.metric_value[data-slot="${slotIndex}"]`)
      .forEach((value) => {
        value.style.display = "none";
        value.setAttribute("hidden", "true");
        value.textContent = "";
        value.classList.remove("positive", "negative");
      });
  }

  // Format metric values
  function formatMetricValue(value, format) {
    if (value === null || value === undefined || isNaN(value)) return "N/A";

    switch (format) {
      case "currency":
        return new Intl.NumberFormat("en-US", {
          style: "currency",
          currency: "USD",
          minimumFractionDigits: value < 1 ? 4 : 2,
          maximumFractionDigits: value < 1 ? 6 : 2,
        }).format(value);
      case "percentage":
        return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
      case "number":
        if (value >= 1e9) {
          return `${(value / 1e9).toFixed(2)}B`;
        } else if (value >= 1e6) {
          return `${(value / 1e6).toFixed(2)}M`;
        } else if (value >= 1e3) {
          return `${(value / 1e3).toFixed(2)}K`;
        }
        return new Intl.NumberFormat("en-US").format(value);
      default:
        return value.toString();
    }
  }

  // Chart state
  let chartInstance = null;
  let chartDataCache = {};
  let currentMetric = "price";
  let currentRange = "24h"; // CHANGED: Default to 24h instead of 7d

  // Update chart when coins change
  function updateMetricChart(coins) {
    console.log("Update chart with:", coins);

    // Update dropdown visibility based on coin count
    updateDropdownOptions(coins.length);

    // Load and render chart
    if (coins.length > 0) {
      loadAndRenderChart(coins);
    } else {
      destroyChart();
    }
  }

  // Update dropdown to show/hide options based on coin count
  function updateDropdownOptions(coinCount) {
    const dropdown = document.querySelector(".metric_dropdown");
    if (!dropdown) return;

    const allOptions = dropdown.querySelectorAll("[data-metric]");

    allOptions.forEach((option) => {
      const metric = option.dataset.metric;
      const isPercentage = metric.includes("%");

      if (coinCount === 1) {
        // Single coin: Show only price, marketcap, volume (hide all percentages)
        if (isPercentage) {
          option.style.display = "none";
        } else {
          option.style.display = "block";
        }
      } else {
        // Multiple coins: Show only percentages
        if (isPercentage) {
          option.style.display = "block";
        } else {
          option.style.display = "none";
        }
      }
    });

    // If current metric is not available for current coin count, switch to appropriate default
    const currentOption = dropdown.querySelector(
      `[data-metric="${currentMetric}"]`
    );
    if (!currentOption || currentOption.style.display === "none") {
      if (coinCount === 1) {
        // Switch to price for single coin
        currentMetric = "price";
      } else {
        // Switch to price% for multiple coins
        currentMetric = "price%";
      }

      // Update active state in dropdown and label
      updateDropdownLabel();
      updateActiveOption();
    } else {
      // Just update the label to reflect current selection
      updateDropdownLabel();
    }
  }

  // Update the dropdown label text
  function updateDropdownLabel() {
    const dropdownLabel = document.querySelector(".metric_dropdown-label");
    if (dropdownLabel) {
      const displayName = metricDisplayNames[currentMetric] || currentMetric;
      dropdownLabel.textContent = displayName;
    }
  }

  // Update active option in dropdown
  function updateActiveOption() {
    const dropdown = document.querySelector(".metric_dropdown");
    if (!dropdown) return;

    const allOptions = dropdown.querySelectorAll("[data-metric]");
    allOptions.forEach((option) => {
      option.classList.remove("active");
      if (option.dataset.metric === currentMetric) {
        option.classList.add("active");
      }
    });
  }

  // Load chart data from GitHub and render
  async function loadAndRenderChart(coins) {
    try {
      // Fetch data for all coins
      const dataPromises = coins.map((coin) => fetchChartData(coin.id));
      const chartDataArray = await Promise.all(dataPromises);

      // Store in cache
      coins.forEach((coin, index) => {
        if (chartDataArray[index]) {
          chartDataCache[coin.id] = chartDataArray[index];
        }
      });

      // Render the chart
      renderChart(coins);
    } catch (error) {
      console.error("Error loading chart data:", error);
    }
  }

  // Fetch chart data from GitHub
  async function fetchChartData(coinId) {
    // Check cache first
    if (chartDataCache[coinId]) {
      return chartDataCache[coinId];
    }

    try {
      const response = await fetch(
        `https://cdn.jsdelivr.net/gh/Edwhord/coingecko-webflow-sync@main/data/charts/${coinId}.json`
      );
      if (!response.ok) {
        console.error(`Failed to fetch chart data for ${coinId}`);
        return null;
      }
      return await response.json();
    } catch (error) {
      console.error(`Error fetching ${coinId}:`, error);
      return null;
    }
  }

  // Render Chart.js chart with lightning style
  function renderChart(coins) {
    const canvas = document.getElementById("metric-chart");
    if (!canvas) {
      console.error("Chart canvas not found");
      return;
    }

    // Destroy existing chart
    if (chartInstance) {
      chartInstance.destroy();
    }

    // Prepare datasets with lightning style
    const datasets = coins
      .map((coin, index) => {
        const coinData = chartDataCache[coin.id];
        if (!coinData) return null;

        const data = extractChartData(coinData, currentMetric, currentRange);

        // Get the actual CSS variable value
        let borderColor = coin.color;

        // If it's a CSS variable, try to get the computed value
        if (borderColor.startsWith("var(--")) {
          const computedStyle = getComputedStyle(document.documentElement);
          const variableName = borderColor.match(/var\((--[^)]+)\)/)[1];
          borderColor =
            computedStyle.getPropertyValue(variableName).trim() || borderColor;
        }

        console.log(`Chart color for ${coin.name}:`, borderColor);

        return {
          label: coin.name,
          data: data,
          borderColor: borderColor,
          borderWidth: 1,
          radius: 0,
          tension: 0, // Smooth curves for lightning style
          fill: false,
        };
      })
      .filter(Boolean);

    if (datasets.length === 0) {
      console.error("No valid datasets to render");
      return;
    }

    // Create chart with lightning style options
    const ctx = canvas.getContext("2d");
    chartInstance = new Chart(ctx, {
      type: "line",
      data: {
        datasets,
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: {
          duration: 1500,
          easing: "easeInOutQuart",
        },
        interaction: {
          intersect: false,
          mode: "index",
        },
        plugins: {
          legend: {
            display: false,
          },
          tooltip: {
            backgroundColor: "rgba(0, 0, 0, 0.8)",
            padding: 8,
            displayColors: true,
            callbacks: {
              label: function (context) {
                const label = context.dataset.label || "";
                const value = context.parsed.y;
                const formatted = formatChartValue(value, currentMetric);
                return `${label}: ${formatted}`;
              },
            },
          },
        },
        scales: {
          x: {
            type: "time",
            time: {
              unit: getTimeUnit(currentRange),
              displayFormats: getDisplayFormats(currentRange),
            },
            grid: {
              display: false,
            },
            ticks: {
              maxTicksLimit: getMaxTicksLimit(currentRange),
            },
          },
          y: {
            beginAtZero: false,
            grid: {
              color: "rgba(255, 255, 255, 0.05)",
            },
            ticks: {
              callback: function (value) {
                return formatChartValue(value, currentMetric);
              },
            },
          },
        },
      },
    });
  }

  // Extract chart data based on metric and range with proper sampling
  function extractChartData(coinData, metric, range) {
    const rangeData = coinData.charts[range];
    if (!rangeData) return [];

    let dataArray;
    switch (metric) {
      case "price":
        dataArray = rangeData.prices;
        break;
      case "price%":
        dataArray = rangeData.prices_percent_change;
        break;
      case "volume":
        dataArray = rangeData.volumes;
        break;
      case "volume%":
        dataArray = rangeData.volumes_percent_change;
        break;
      case "marketcap":
        dataArray = rangeData.market_caps;
        break;
      case "marketcap%":
        dataArray = rangeData.market_caps_percent_change;
        break;
      default:
        dataArray = rangeData.prices;
    }

    return dataArray.map(([timestamp, value]) => ({
      x: timestamp,
      y: value,
    }));
  }

  // Format chart value for display
  function formatChartValue(value, metric) {
    if (metric.includes("%")) {
      return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
    }
    if (metric === "price" || metric === "marketcap") {
      if (value >= 1e9) {
        return `$${(value / 1e9).toFixed(2)}B`;
      } else if (value >= 1e6) {
        return `$${(value / 1e6).toFixed(2)}M`;
      } else if (value >= 1e3) {
        return `$${(value / 1e3).toFixed(2)}K`;
      }
      return `$${value.toFixed(2)}`;
    }
    if (metric === "volume") {
      if (value >= 1e9) {
        return `$${(value / 1e9).toFixed(2)}B`;
      } else if (value >= 1e6) {
        return `$${(value / 1e6).toFixed(2)}M`;
      }
      return `$${value.toFixed(0)}`;
    }
    return value.toString();
  }

  // Get appropriate time unit for range
  function getTimeUnit(range) {
    switch (range) {
      case "24h":
        return "hour";
      case "7d":
        return "day";
      case "30d":
        return "day";
      case "1y":
        return "month";
      default:
        return "day";
    }
  }

  // Get display formats for dates
  function getDisplayFormats(range) {
    switch (range) {
      case "24h":
        return {
          hour: "ha",
        };
      case "7d":
        return {
          day: "MMM d",
        };
      case "30d":
        return {
          day: "MMM d",
        };
      case "1y":
        return {
          month: "MMM yyyy",
        };
      default:
        return {
          day: "MMM d",
        };
    }
  }

  // Get maximum ticks limit for each range
  function getMaxTicksLimit(range) {
    switch (range) {
      case "24h":
        return 6; // Show 6 time labels for 24h
      case "7d":
        return 7; // Show 7 time labels for 7d
      case "30d":
        return 6; // Show 6 time labels for 30d
      case "1y":
        return 6; // Show 6 time labels for 1y
      default:
        return 6;
    }
  }

  // Destroy chart instance
  function destroyChart() {
    if (chartInstance) {
      chartInstance.destroy();
      chartInstance = null;
    }
  }

  // Handle dropdown metric selection
  document.querySelector(".metric_dropdown")?.addEventListener("click", (e) => {
    const option = e.target.closest("[data-metric]");
    if (!option) return;

    currentMetric = option.dataset.metric;

    // Update active state and label
    updateActiveOption();
    updateDropdownLabel();

    renderChart(activeCoins);
  });

  // Handle range button clicks
  document.querySelectorAll(".metric_graph-button").forEach((btn) => {
    btn.addEventListener("click", () => {
      // Remove active class from all buttons
      document.querySelectorAll(".metric_graph-button").forEach((b) => {
        b.classList.remove("active");
      });

      // Add active class to clicked button
      btn.classList.add("active");

      // Update range and re-render
      currentRange = btn.dataset.range;
      renderChart(activeCoins);
    });
  });

  // Initialize 24h as active on page load
  function initializeDefaultRange() {
    // Set 24h as active range
    currentRange = "24h";

    // Update UI to show 24h as active
    document.querySelectorAll(".metric_graph-button").forEach((btn) => {
      btn.classList.remove("active");
      if (btn.dataset.range === "24h") {
        btn.classList.add("active");
      }
    });
  }

  // Initialize metrics on page load
  function initializeMetrics() {
    // Load saved metrics first
    loadMetricsFromStorage();

    // Update empty states based on loaded coins
    updateEmptyStates();

    // Initialize dropdown and range
    updateDropdownLabel();
    initializeDefaultRange();

    // If coins were loaded, update the chart
    if (activeCoins.length > 0) {
      updateMetricChart(activeCoins);
    }

    // === NEW: Initialize mobile handle previews ===
    updateMobileHandlePreviews();
  }

  // Initialize on page load
  initializeMetrics();
});
