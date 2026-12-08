document.addEventListener("DOMContentLoaded", function () {
  const toggleElements = document.querySelectorAll(".menu_button-wrapper");
  const activeClass = "overflow-visible";

  // Handle click on toggle elements
  toggleElements.forEach((element) => {
    element.addEventListener("click", function (e) {
      // REMOVED: e.stopPropagation();
      // REMOVED: e.preventDefault();

      const isCurrentlyActive = this.classList.contains(activeClass);

      // Close all other open menus first
      toggleElements.forEach((el) => {
        if (el !== this) {
          el.classList.remove(activeClass);
        }
      });

      // Toggle the clicked element
      if (!isCurrentlyActive) {
        this.classList.add(activeClass);
      } else {
        this.classList.remove(activeClass);
      }
    });
  });

  // Close all menus when clicking anywhere else on the page
  document.addEventListener("click", function (e) {
    let clickedInsideToggle = false;
    toggleElements.forEach((element) => {
      if (element.contains(e.target)) {
        clickedInsideToggle = true;
      }
    });

    if (!clickedInsideToggle) {
      toggleElements.forEach((element) => {
        element.classList.remove(activeClass);
      });
    }
  });

  document.addEventListener("keydown", function (e) {
    if (e.key === "Escape") {
      toggleElements.forEach((element) => {
        element.classList.remove(activeClass);
      });
    }
  });
});

//change box colour to green/red depending on rise/fall
document.addEventListener("DOMContentLoaded", () => {
  const changeBoxes = document.querySelectorAll(".change-box");

  changeBoxes.forEach((box) => {
    const el = box.querySelector(".change-24h");
    const hiddenText = box.querySelector(".tray_text-hidden");
    const arrow = box.querySelector(".arrow-icon");

    if (!el) return;

    // FIXED: Get the value from hidden text if available, otherwise from display text
    let raw, value;

    if (hiddenText && hiddenText.textContent.trim()) {
      // Use hidden text which contains the sign
      raw = hiddenText.textContent.trim();
      value = parseFloat(raw);
    } else {
      // Fallback to display text (for elements not using hidden text pattern)
      raw = el.textContent.trim();
      value = parseFloat(raw);
    }

    // hide if not a number
    if (isNaN(value)) {
      box.style.display = "none";
      return;
    }

    // show absolute value, e.g. 2.34%
    el.textContent = Math.abs(value).toFixed(2) + "%";

    // remove any previous state classes
    box.classList.remove("is-positive", "is-negative");
    if (arrow) arrow.classList.remove("green", "red");

    // apply state
    if (value > 0) {
      box.classList.add("is-positive");
      if (arrow) arrow.classList.add("green");
    } else if (value < 0) {
      box.classList.add("is-negative");
      if (arrow) arrow.classList.add("red");
    } else {
      // treat zero as neutral/positive
      box.classList.add("is-positive");
      if (arrow) arrow.classList.add("green");
    }
  });
});
//add commas to price
document.querySelectorAll(".coin-price").forEach((priceEl) => {
  const rawText = priceEl.textContent.replace(/[^0-9.]/g, ""); // keep digits & decimals
  if (rawText) {
    const formatted = Number(rawText).toLocaleString("en-US", {
      minimumFractionDigits: 0,
      maximumFractionDigits: 8, // keeps small decimals like 0.00123456
    });
    priceEl.textContent = formatted;
  }
});

//shorten long figures
document.querySelectorAll(".tray_number-text").forEach((capEl) => {
  const raw = capEl.textContent.replace(/[^0-9.]/g, "");
  const num = parseFloat(raw);

  if (isNaN(num)) return;

  let formatted;

  if (num >= 1_000_000_000_000) {
    formatted = `${(num / 1_000_000_000_000).toFixed(2)}T`;
  } else if (num >= 1_000_000_000) {
    formatted = `${(num / 1_000_000_000).toFixed(2)}B`;
  } else if (num >= 1_000_000) {
    formatted = `${(num / 1_000_000).toFixed(2)}M`;
  } else {
    formatted = num.toLocaleString("en-US");
  }

  capEl.textContent = formatted;
});

// tooltips for coin name truncation
document.querySelectorAll(".tray_name-text").forEach((el) => {
  el.setAttribute("title", el.textContent.trim());
});

// Get all dropdown options
const dropdownOptions = document.querySelectorAll(".dropdown-option");
const dropdownTrigger = document.querySelector(".dropdown-trigger");
const dropdownMenu = document.querySelector(".dropdown-menu");

// Toggle dropdown open/close (optional, if not using Webflow interactions)
if (dropdownTrigger && dropdownMenu) {
  dropdownTrigger.addEventListener("click", () => {
    dropdownMenu.classList.toggle("is-open");
  });
}

// Handle option clicks
dropdownOptions.forEach((option) => {
  option.addEventListener("click", () => {
    const selectedRange = option.dataset.range; // e.g., "24h"

    // Update active state on dropdown options
    dropdownOptions.forEach((opt) => opt.classList.remove("active"));
    option.classList.add("active");

    // Remove active class from all period data
    document.querySelectorAll(".period-data").forEach((el) => {
      el.classList.remove("active");
    });

    // Add active class to selected range data
    document
      .querySelectorAll(`.period-data[data-range="${selectedRange}"]`)
      .forEach((el) => {
        el.classList.add("active");
      });

    // Remove active class from all sort buttons
    document.querySelectorAll(".tray_sort-button.data-range").forEach((btn) => {
      btn.classList.remove("active");
    });

    // Add active class to selected range button
    document
      .querySelectorAll(
        `.tray_sort-button.data-range[data-range="${selectedRange}"]`
      )
      .forEach((btn) => {
        btn.classList.add("active");
      });

    // Close dropdown
    if (dropdownMenu) {
      dropdownMenu.classList.remove("is-open");
    }
  });
});

// Handle modal open
document.addEventListener("click", function (e) {
  if (e.target.hasAttribute("data-open-modal")) {
    const modalId = e.target.getAttribute("data-open-modal");
    const modal = document.getElementById(modalId);
    modal.style.display = "block";

    // Make options focusable
    modal.querySelectorAll('[tabindex="-1"]').forEach((opt) => {
      opt.setAttribute("tabindex", "0");
    });

    // Focus first option
    modal.querySelector('[tabindex="0"]')?.focus();
  }
});

// Handle escape key
document.addEventListener("keydown", function (e) {
  if (e.key === "Escape") {
    const openModal = document.querySelector('[aria-modal="true"]');
    if (openModal) {
      openModal.style.display = "none";
      // Reset tabindex
      openModal.querySelectorAll('[tabindex="0"]').forEach((opt) => {
        opt.setAttribute("tabindex", "-1");
      });
    }
  }
});

// Handle arrow keys in modal
document.addEventListener("keydown", function (e) {
  const modal = document.querySelector('[aria-modal="true"]');
  if (!modal || !e.key.startsWith("Arrow")) return;

  const options = Array.from(modal.querySelectorAll('[tabindex="0"]'));
  const currentIndex = options.indexOf(document.activeElement);

  if (e.key === "ArrowDown") {
    const next = options[currentIndex + 1] || options[0];
    next?.focus();
  }

  if (e.key === "ArrowUp") {
    const prev = options[currentIndex - 1] || options[options.length - 1];
    prev?.focus();
  }

  e.preventDefault();
});

// Add to elements: data-clickable="true"
document.addEventListener("keydown", function (e) {
  if (e.key === "Enter") {
    const focused = document.activeElement;
    if (
      focused.hasAttribute("data-clickable") ||
      focused.hasAttribute("onclick") ||
      focused.classList.contains("clickable")
    ) {
      focused.click();
      e.preventDefault();
    }
  }
});

document.addEventListener("DOMContentLoaded", function () {
  const wrapper = document.querySelector(".metric_graph-embed-wrapper");
  const horizontalLine = document.querySelector(".graph-line-horizontal");
  const verticalLine = document.querySelector(".graph-line-vert");

  if (!wrapper || !horizontalLine || !verticalLine) return;

  // Set initial state
  horizontalLine.style.opacity = "0";
  verticalLine.style.opacity = "0";

  wrapper.addEventListener("mousemove", function (e) {
    const rect = wrapper.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const y = e.clientY - rect.top;

    // Use CSS transforms for smooth movement
    horizontalLine.style.transform = `translate3d(0, ${y}px, 0)`;
    verticalLine.style.transform = `translate3d(${x}px, 0, 0)`;

    horizontalLine.style.opacity = "1";
    verticalLine.style.opacity = "1";
  });

  wrapper.addEventListener("mouseleave", function () {
    horizontalLine.style.opacity = "0";
    verticalLine.style.opacity = "0";
  });
});
