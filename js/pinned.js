// Pinned coins management - Slot-based pattern
const MAX_PINNED = 3;
const pinnedCoins = []; // Store pinned coin data in memory

// Get coin data from button or card
function getCoinDataFromElement(element) {
  const btn = element
    .closest(".coin_tray-content")
    ?.querySelector(".add-to-metrics-btn");
  if (!btn) {
    console.error("Add to metrics button not found");
    return null;
  }

  let ticker = btn.dataset.coinTicker || btn.dataset.coinSymbol;
  if (!ticker) {
    const tickerElement = element
      .closest(".coin_tray-content")
      ?.querySelector(".coin-ticker");
    if (tickerElement) {
      ticker = tickerElement.textContent.trim();
    }
  }
  if (!ticker) {
    ticker = btn.dataset.coinName;
  }

  const coinData = {
    id: btn.dataset.coinId,
    name: btn.dataset.coinName,
    ticker: ticker,
    image: btn.dataset.coinImage,
    price: parseFloat(btn.dataset.price),
    change24: parseFloat(
      btn.dataset.change24 ||
        btn.dataset.change_24h ||
        btn.dataset.priceChange24h
    ),
    change7d: parseFloat(btn.dataset.change7d || btn.dataset.change_7d),
    change30d: parseFloat(btn.dataset.change30d || btn.dataset.change_30d),
    change1y: parseFloat(btn.dataset.change1y || btn.dataset.change_1y),
    marketcap: parseFloat(btn.dataset.marketcap || btn.dataset.market_cap),
    volume: parseFloat(btn.dataset.volume),
    coingeckoId: btn.dataset.coinId,
  };

  console.log("Coin data extracted:", coinData);
  return coinData;
}

// Pin a coin to next available slot
function pinCoin(coinData) {
  if (pinnedCoins.find((coin) => coin.id === coinData.id)) {
    console.log("Coin already pinned");
    return false;
  }

  if (pinnedCoins.length >= MAX_PINNED) {
    alert(`Maximum ${MAX_PINNED} coins can be pinned`);
    return false;
  }

  const slotIndex = pinnedCoins.length + 1;
  const slot = document.querySelector(`.pinned_card[data-slot="${slotIndex}"]`);

  if (!slot) {
    console.error("Slot not found!");
    return false;
  }

  pinnedCoins.push({
    id: coinData.id,
    name: coinData.name,
    ticker: coinData.ticker,
    image: coinData.image,
    price: coinData.price,
    change24: coinData.change24,
    coingeckoId: coinData.coingeckoId,
    slot: slotIndex,
  });

  populateSlot(slot, coinData);
  slot.style.display = "flex";
  slot.removeAttribute("hidden");
  updatePinMenuOptions();
  savePinnedToStorage();

  console.log(`Pinned: ${coinData.name} to slot ${slotIndex}`);
  return true;
}

// Unpin a coin by slot index
function unpinCoin(slotIndex) {
  const slot = document.querySelector(`.pinned_card[data-slot="${slotIndex}"]`);
  if (!slot) return false;

  clearSlot(slot);

  const coinIndex = pinnedCoins.findIndex((coin) => coin.slot === slotIndex);
  if (coinIndex !== -1) {
    pinnedCoins.splice(coinIndex, 1);
  }

  reflowSlots();
  updatePinMenuOptions();
  savePinnedToStorage();

  console.log(`Unpinned slot ${slotIndex}`);
  return true;
}

// Populate a slot with coin data - FIXED VERSION
function populateSlot(slot, coinData) {
  console.log("Populating slot with:", coinData);

  // Hide empty state
  const emptyState = slot.querySelector(".pinned_card-empty");
  if (emptyState) {
    emptyState.style.display = "none";
  }

  // Set name
  const nameElement = slot.querySelector(".coin-name");
  if (nameElement) {
    nameElement.textContent = coinData.name;
  }

  // Set ticker - FIXED: Better logging
  const tickerElement = slot.querySelector(".coin-ticker");
  if (tickerElement) {
    tickerElement.textContent = coinData.ticker || "N/A";
    console.log(`Set ticker to: "${coinData.ticker}"`);
  } else {
    console.warn("Ticker element not found in slot");
  }

  // Set logo
  const logoContainer = slot.querySelector(".coin-logo");
  if (logoContainer) {
    const imgElement = logoContainer.querySelector("img");
    if (imgElement) {
      const imageUrl = coinData.image.replace("/large/", "/small/");
      imgElement.src = imageUrl;
      imgElement.alt = `${coinData.name} logo`;
      imgElement.loading = "lazy";
    }
  }

  // Set price
  const priceElement = slot.querySelector(".coin-price.large");
  if (priceElement) {
    priceElement.textContent = formatCurrency(coinData.price);
  }

  // Set 24h change - FIXED: Set hidden text FIRST, then trigger styling
  const changeBox = slot.querySelector(".change-box");
  const changeElement = slot.querySelector(".change-24h");
  const hiddenText = slot.querySelector(".tray_text-hidden");
  const arrow = slot.querySelector(".arrow-icon");

  if (changeElement && !isNaN(coinData.change24)) {
    const change = coinData.change24;

    // IMPORTANT: Set the hidden text FIRST with the signed value
    if (hiddenText) {
      hiddenText.textContent = `${change >= 0 ? "+" : ""}${change.toFixed(2)}%`;
    }

    // Then set the display value (absolute value, no sign)
    changeElement.textContent = `${Math.abs(change).toFixed(2)}%`;

    // Show the change box
    if (changeBox) {
      changeBox.style.display = "flex";

      // Manually apply the styling (don't rely on DOMContentLoaded script)
      changeBox.classList.remove("is-positive", "is-negative");
      if (arrow) {
        arrow.classList.remove("green", "red");
      }

      // Apply state based on value from hiddenText
      const hiddenValue = hiddenText
        ? parseFloat(hiddenText.textContent)
        : change;

      if (hiddenValue > 0) {
        changeBox.classList.add("is-positive");
        if (arrow) arrow.classList.add("green");
      } else if (hiddenValue < 0) {
        changeBox.classList.add("is-negative");
        if (arrow) arrow.classList.add("red");
      } else {
        // Treat zero as neutral/positive
        changeBox.classList.add("is-positive");
        if (arrow) arrow.classList.add("green");
      }

      console.log(
        `Set 24h change: ${change}% (displayed as ${Math.abs(change).toFixed(
          2
        )}%), hiddenValue: ${hiddenValue}`
      );
    }
  }
  // Load sparkline chart
  const chartContainer = slot.querySelector(".pinned_graph-embed");
  if (chartContainer) {
    let canvas = chartContainer.querySelector("canvas");
    if (!canvas) {
      canvas = chartContainer.querySelector("div canvas");
    }

    if (canvas) {
      canvas.setAttribute("data-coin-id", coinData.coingeckoId);
      loadPinnedSparkline(canvas, coinData.coingeckoId, coinData.change24);
    }
  }
}

// Clear slot content and show empty state
function clearSlot(slot) {
  const emptyState = slot.querySelector(".pinned_card-empty");
  if (emptyState) {
    emptyState.style.display = "flex";
  }

  // Clear name using data attribute
  const nameElement = slot.querySelector("[data-pinned='name']");
  if (nameElement) nameElement.textContent = "";

  // Clear ticker using data attribute
  const tickerElement = slot.querySelector("[data-pinned='ticker']");
  if (tickerElement) tickerElement.textContent = "";

  // Clear logo using data attribute
  const logoElement = slot.querySelector("[data-pinned='logo']");
  if (logoElement) {
    const imgElement = logoElement.querySelector("img");
    if (imgElement) {
      imgElement.src = "";
      imgElement.alt = "";
    }
  }

  // Clear price using data attribute
  const priceElement = slot.querySelector("[data-pinned='price']");
  if (priceElement) priceElement.textContent = "";

  // Clear change box
  const changeBox = slot.querySelector(".change-box");
  const changeElement = slot.querySelector(".change-24h");
  const hiddenText = slot.querySelector(".tray_text-hidden");
  const arrow = slot.querySelector(".arrow-icon");

  if (changeElement) {
    changeElement.textContent = "";
  }

  if (hiddenText) {
    hiddenText.textContent = "";
  }

  if (changeBox) {
    changeBox.style.display = "none";
    changeBox.classList.remove("is-positive", "is-negative");
  }

  if (arrow) {
    arrow.classList.remove("green", "red");
  }

  // Clear chart canvas
  const chartContainer = slot.querySelector(".pinned_graph-embed");
  if (chartContainer) {
    const canvas = chartContainer.querySelector("canvas");
    if (canvas) {
      canvas.removeAttribute("data-coin-id");
      const ctx = canvas.getContext("2d");
      if (ctx) {
        ctx.clearRect(0, 0, canvas.width, canvas.height);
      }
    }
  }
}

// Reflow slots after unpinning
function reflowSlots() {
  console.log("Reflowing slots with coins:", pinnedCoins);

  // Clear all slots
  document.querySelectorAll(".pinned_card").forEach((slot) => {
    clearSlot(slot);
  });

  // Re-populate with remaining coins
  pinnedCoins.forEach((coin, index) => {
    const newSlot = index + 1;
    const slot = document.querySelector(`.pinned_card[data-slot="${newSlot}"]`);
    if (!slot) return;

    coin.slot = newSlot;

    populateSlot(slot, {
      id: coin.id,
      name: coin.name,
      ticker: coin.ticker,
      image: coin.image,
      price: coin.price,
      change24: coin.change24,
      coingeckoId: coin.coingeckoId,
    });

    slot.style.display = "flex";
    slot.removeAttribute("hidden");
  });
}

// Format currency
function formatCurrency(value) {
  if (value === null || value === undefined || isNaN(value)) return "N/A";

  return new Intl.NumberFormat("en-US", {
    minimumFractionDigits: value < 1 ? 4 : 2,
    maximumFractionDigits: value < 1 ? 6 : 2,
  }).format(value);
}

// Update pin/unpin menu options
function updatePinMenuOptions() {
  const pinnedIds = pinnedCoins.map((coin) => coin.id);
  const isPinnedFull = pinnedCoins.length >= MAX_PINNED;

  document.querySelectorAll(".menu_button-wrapper").forEach((menuWrapper) => {
    const pinOption = menuWrapper.querySelector(".pin_option");
    const unpinOption = menuWrapper.querySelector(".unpin_option");
    const pinnedRemoveBtn = menuWrapper.querySelector(
      ".pinned_remove-btn.tray-option"
    );
    const addBtn = menuWrapper.querySelector(".add-to-metrics-btn");

    if (!addBtn || !addBtn.dataset.coinId) return;

    const coinId = addBtn.dataset.coinId;
    const isPinned = pinnedIds.includes(coinId);

    if (pinOption) {
      if (isPinned) {
        pinOption.style.display = "none";
      } else if (isPinnedFull) {
        pinOption.style.display = "flex";
        pinOption.style.opacity = "0.5";
        pinOption.style.cursor = "not-allowed";
        pinOption.style.pointerEvents = "none";
      } else {
        pinOption.style.display = "flex";
        pinOption.style.opacity = "1";
        pinOption.style.cursor = "pointer";
        pinOption.style.pointerEvents = "auto";
      }
    }

    if (unpinOption) {
      unpinOption.style.display = "none";
    }

    if (pinnedRemoveBtn) {
      if (isPinned) {
        pinnedRemoveBtn.style.display = "flex";
        pinnedRemoveBtn.style.opacity = "1";
        pinnedRemoveBtn.style.cursor = "pointer";
        pinnedRemoveBtn.style.pointerEvents = "auto";
      } else {
        pinnedRemoveBtn.style.display = "none";
      }
    }
  });
}

// Save pinned coins to localStorage
function savePinnedToStorage() {
  try {
    const dataToSave = pinnedCoins.map((coin) => ({
      id: coin.id,
      name: coin.name,
      ticker: coin.ticker,
      image: coin.image,
      price: coin.price,
      change24: coin.change24,
      coingeckoId: coin.coingeckoId,
    }));
    localStorage.setItem("pinnedCoins", JSON.stringify(dataToSave));
  } catch (e) {
    console.error("Error saving pinned coins:", e);
  }
}

// Load pinned coins from localStorage - FIXED with better ticker extraction
function loadPinnedFromStorage() {
  try {
    const saved = localStorage.getItem("pinnedCoins");
    if (!saved) return;

    const savedCoins = JSON.parse(saved);

    savedCoins.forEach((savedCoin) => {
      // Check if coin still exists in DOM
      const addBtn = document.querySelector(
        `.add-to-metrics-btn[data-coin-id="${savedCoin.id}"]`
      );

      if (addBtn) {
        // Try multiple ways to get the ticker
        let ticker = addBtn.dataset.coinTicker || addBtn.dataset.coinSymbol;

        // If not in dataset, try to find it in the DOM
        if (!ticker) {
          const trayContent = addBtn.closest(".coin_tray-content");
          if (trayContent) {
            const tickerElement = trayContent.querySelector(".coin-ticker");
            if (tickerElement) {
              ticker = tickerElement.textContent.trim();
            }
          }
        }

        // Last fallback: use saved ticker or coin name
        if (!ticker) {
          ticker = savedCoin.ticker || addBtn.dataset.coinName;
        }

        // Get FRESH data from the DOM (newly published CMS data)
        const freshCoinData = {
          id: addBtn.dataset.coinId,
          name: addBtn.dataset.coinName,
          ticker: ticker,
          image: addBtn.dataset.coinImage,
          price: parseFloat(addBtn.dataset.price),
          change24: parseFloat(
            addBtn.dataset.change24 ||
              addBtn.dataset.change_24h ||
              addBtn.dataset.priceChange24h
          ),
          coingeckoId: addBtn.dataset.coinId,
        };

        console.log("Loading pinned coin with ticker:", ticker, freshCoinData);

        // Pin with FRESH data, not old localStorage data
        pinCoin(freshCoinData);
      }
    });
  } catch (e) {
    console.error("Error loading pinned coins:", e);
  }
}

// Setup event handlers
function setupPinHandlers() {
  document.addEventListener("click", (e) => {
    // Pin option click
    if (e.target.closest(".pin_option")) {
      const pinOption = e.target.closest(".pin_option");
      const menuWrapper = pinOption.closest(".menu_button-wrapper");
      const coinData = getCoinDataFromElement(menuWrapper);

      if (coinData) {
        pinCoin(coinData);
        const menu = menuWrapper.querySelector(".menu_dropdown");
        if (menu) menu.style.display = "none";
      }
    }

    // Remove from pinned button
    if (e.target.closest(".pinned_remove-btn.tray-option")) {
      const removeBtn = e.target.closest(".pinned_remove-btn.tray-option");
      const menuWrapper = removeBtn.closest(".menu_button-wrapper");
      const addBtn = menuWrapper?.querySelector(".add-to-metrics-btn");
      const coinId = addBtn?.dataset.coinId;

      if (coinId) {
        const coin = pinnedCoins.find((c) => c.id === coinId);
        if (coin) {
          unpinCoin(coin.slot);
        }
        const menu = menuWrapper.querySelector(".menu_dropdown");
        if (menu) menu.style.display = "none";
      }
    }

    // Remove button on pinned cards
    if (e.target.closest(".pinned_remove-btn")) {
      const removeBtn = e.target.closest(".pinned_remove-btn");
      const card = removeBtn.closest(".pinned_card");
      if (card) {
        const slotIndex = parseInt(card.dataset.slot);
        unpinCoin(slotIndex);
      }
    }

    // Empty state click
    if (e.target.closest(".pinned_card-empty")) {
      const searchField = document.querySelector(".search_text-field");
      if (searchField) {
        searchField.focus();
        searchField.click();
      }
    }
  });
}

// Sparkline cache
const sparklineCache = {};

// Load sparkline with color based on trend
async function loadPinnedSparkline(canvas, coinId, change24) {
  if (!canvas || !coinId) {
    console.warn("Canvas or coinId missing for sparkline");
    return;
  }

  try {
    let chartData = sparklineCache[coinId];

    if (!chartData) {
      const response = await fetch(
        `https://cdn.jsdelivr.net/gh/Edwhord/coingecko-webflow-sync@main/data/charts/${coinId}.json`
      );

      if (!response.ok) {
        console.error(`Failed to fetch sparkline data for ${coinId}`);
        return;
      }

      chartData = await response.json();
      sparklineCache[coinId] = chartData;
    }

    const priceData = chartData.charts["24h"]?.prices || [];

    if (priceData.length === 0) {
      console.warn("No price data available for sparkline");
      return;
    }

    renderSparkline(canvas, priceData, change24);
  } catch (error) {
    console.error(`Error loading sparkline for ${coinId}:`, error);
  }
}

// Render sparkline with color based on change24
function renderSparkline(canvas, priceData, change24) {
  const ctx = canvas.getContext("2d");
  if (!ctx) return;

  ctx.clearRect(0, 0, canvas.width, canvas.height);

  if (canvas.width === 0) {
    canvas.width = canvas.offsetWidth || 200;
    canvas.height = canvas.offsetHeight || 60;
  }

  const width = canvas.width;
  const height = canvas.height;
  const padding = 4;

  const values = priceData.map(([timestamp, value]) => value);
  const minValue = Math.min(...values);
  const maxValue = Math.max(...values);
  const valueRange = maxValue - minValue;

  // Use change24 to determine color
  const lineColor = change24 >= 0 ? "#10b981" : "#ef4444";

  ctx.beginPath();
  ctx.strokeStyle = lineColor;
  ctx.lineWidth = 5;
  ctx.lineJoin = "round";

  values.forEach((value, index) => {
    const x = (index / (values.length - 1)) * (width - padding * 2) + padding;
    const y =
      height -
      padding -
      ((value - minValue) / valueRange) * (height - padding * 2);

    if (index === 0) {
      ctx.moveTo(x, y);
    } else {
      ctx.lineTo(x, y);
    }
  });

  ctx.stroke();
}

// Initialize empty states
function initializeEmptyStates() {
  document.querySelectorAll(".pinned_card").forEach((slot) => {
    const slotIndex = parseInt(slot.dataset.slot);
    const hasCoin = pinnedCoins.find((coin) => coin.slot === slotIndex);

    const emptyState = slot.querySelector(".pinned_card-empty");
    if (emptyState) {
      emptyState.style.display = hasCoin ? "none" : "flex";
    }
  });
}

// Initialize pinned feature
function initPinnedFeature() {
  console.log("Initializing pinned coins feature...");
  initializeEmptyStates();
  loadPinnedFromStorage();
  setupPinHandlers();
  updatePinMenuOptions();
  console.log("Pinned feature ready. Current pinned:", pinnedCoins);
}

// Refresh after API update
function refreshPinnedAfterAPIUpdate() {
  console.log("Refreshing pinned coins after API update...");
  pinnedCoins.length = 0;
  document.querySelectorAll(".pinned_card").forEach((slot) => {
    clearSlot(slot);
  });
  loadPinnedFromStorage();
  updatePinMenuOptions();
}

// Initialize
if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", initPinnedFeature);
} else {
  initPinnedFeature();
}

window.refreshPinnedCoins = refreshPinnedAfterAPIUpdate;
