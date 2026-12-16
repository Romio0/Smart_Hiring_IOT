
/* =========================================
   Smart Hiring - Candidate Profile
========================================= */

const params = new URLSearchParams(window.location.search);

const applicationId = params.get("application_id");

let currentApplication = null;

/* =========================================
   DOM Elements
========================================= */

const loadingState = document.getElementById("loading-state");
const errorState = document.getElementById("error-state");
const profileContainer = document.getElementById("candidate-profile");

const errorMessage = document.getElementById("error-message");
const retryButton = document.getElementById("retry-button");

const decisionSelect = document.getElementById("decision-select");
const saveDecisionButton = document.getElementById("save-decision");
const decisionFeedback = document.getElementById("decision-feedback");

/* =========================================
   Helpers
========================================= */

function escapeHTML(value) {
    return String(value ?? "").replace(/[&<>"']/g, character => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#039;"
    })[character]);
}

function formatValue(value) {
    return value === null || value === undefined || value === ""
        ? "Not available"
        : escapeHTML(value);
}

function formatDate(value) {
    if (!value) return "Not available";

    const date = new Date(value);

    if (Number.isNaN(date.getTime())) {
        return formatValue(value);
    }

    return date.toLocaleString();
}

function showLoading() {
    loadingState.classList.remove("hidden");
    errorState.classList.add("hidden");
    profileContainer.classList.add("hidden");
}

function showError(message) {
    loadingState.classList.add("hidden");
    profileContainer.classList.add("hidden");
    errorState.classList.remove("hidden");

    errorMessage.textContent = message;
}

function showProfile() {
    loadingState.classList.add("hidden");
    errorState.classList.add("hidden");
    profileContainer.classList.remove("hidden");
}

function formatDecision(decision) {
    return String(decision || "NEW").toUpperCase();
}

function formatBreakdownLabel(label) {
    return String(label)
        .replaceAll("_", " ")
        .replace(/\b\w/g, character => character.toUpperCase());
}

/* =========================================
   Load Candidate
========================================= */

async function loadCandidate() {
    if (!applicationId) {
        showError(
            "Application ID is missing. Open this page using an application ID."
        );
        return;
    }

    showLoading();

    try {
        const application = await api.get(
            `/applications/${encodeURIComponent(applicationId)}`
        );

        currentApplication = application;

        renderCandidate(application);
        showProfile();

    } catch (error) {
        showError(
            error.message || "Failed to load candidate information."
        );
    }
}

/* =========================================
   Render Candidate Information
========================================= */

function renderCandidate(application) {
    const candidate = application.candidate || {};

    const name = candidate.name || "Unknown Candidate";

    document.getElementById("candidate-name").textContent = name;

    document.getElementById("candidate-avatar").textContent =
        name.charAt(0).toUpperCase();

    document.getElementById("candidate-email").textContent =
        candidate.email || "No email available";

    document.getElementById("application-id").textContent =
        application.application_id || "-";

    document.getElementById("job-id").textContent =
        application.job_id ?? "-";

    document.getElementById("candidate-phone").textContent =
        candidate.phone || "Not available";

    document.getElementById("candidate-location").textContent =
        candidate.location || "Not available";

    document.getElementById("candidate-experience").textContent =
        application.years_experience == null
            ? "Not available"
            : `${application.years_experience} years`;

    document.getElementById("candidate-education").textContent =
        application.education || "Not available";

    document.getElementById("applied-at").textContent =
        formatDate(application.applied_at);

    document.getElementById("processing-status").textContent =
        application.processing_status || "Unknown";

    document.getElementById("candidate-score").textContent =
        application.score == null
            ? "Pending"
            : application.score;

    document.getElementById("candidate-rank").textContent =
        application.rank == null
            ? "Not Ranked"
            : `#${application.rank}`;

    document.getElementById("knockout-status").textContent =
        application.knocked_out ? "Knocked Out" : "Eligible";

    const decision = formatDecision(application.decision);

    const decisionBadge = document.getElementById("candidate-decision");

    decisionBadge.textContent = decision;
    decisionBadge.className =
        `decision-badge decision-${decision.toLowerCase()}`;

    decisionSelect.value = decision;

    renderBreakdown(application.breakdown);
    renderSkills("matched-skills", application.matched_skills, "matched");
    renderSkills("missing-skills", application.missing_skills, "missing");
    renderSkills("all-skills", application.skills, "neutral");
}

/* =========================================
   Render Score Breakdown
========================================= */

function renderBreakdown(breakdown) {
    const container = document.getElementById("score-breakdown");

    if (!breakdown || Object.keys(breakdown).length === 0) {
        container.innerHTML = `
            <p class="no-data">
                Score breakdown is not available yet.
            </p>
        `;
        return;
    }

    container.innerHTML = Object.entries(breakdown).map(([key, value]) => {
        const numericValue = Number(value);

        const percentage = Number.isFinite(numericValue)
            ? Math.max(0, Math.min(100, numericValue * 100))
            : 0;

        return `
            <div class="breakdown-item">

                <div class="breakdown-heading">
                    <strong>${escapeHTML(formatBreakdownLabel(key))}</strong>
                    <span>${percentage.toFixed(1)}%</span>
                </div>

                <div class="progress-track">
                    <div
                        class="progress-fill"
                        style="width: ${percentage}%"
                    ></div>
                </div>

            </div>
        `;
    }).join("");
}

/* =========================================
   Render Skills
========================================= */

function renderSkills(elementId, skills, type) {
    const container = document.getElementById(elementId);

    if (!Array.isArray(skills) || skills.length === 0) {
        container.innerHTML = `
            <span class="no-data">No skills available.</span>
        `;
        return;
    }

    const cssClass = type === "missing"
        ? "skill-tag missing"
        : type === "matched"
            ? "skill-tag"
            : "skill-tag neutral";

    container.innerHTML = skills.map(skill => `
        <span class="${cssClass}">
            ${escapeHTML(skill)}
        </span>
    `).join("");
}

/* =========================================
   Update Recruiter Decision
========================================= */

async function updateDecision() {
    if (!currentApplication || !applicationId) {
        return;
    }

    const decision = decisionSelect.value;

    saveDecisionButton.disabled = true;
    decisionFeedback.textContent = "Saving decision...";

    try {
        await api.patch(
            `/applications/${encodeURIComponent(applicationId)}/decision`,
            {
                decision: decision
            }
        );

        currentApplication.decision = decision;

        const badge = document.getElementById("candidate-decision");

        badge.textContent = decision;
        badge.className =
            `decision-badge decision-${decision.toLowerCase()}`;

        decisionFeedback.textContent =
            "Decision updated successfully.";

    } catch (error) {
        decisionFeedback.textContent =
            error.message || "Failed to update decision.";

    } finally {
        saveDecisionButton.disabled = false;
    }
}

/* =========================================
   Navigation
========================================= */

function setupNavigation() {
    const backButton = document.getElementById("back-to-applications");

    const jobId = params.get("job_id") ||
        (currentApplication?.job_id ?? "");

    if (jobId) {
        backButton.href =
            `applications.html?job_id=${encodeURIComponent(jobId)}`;
    }
}

/* =========================================
   Events
========================================= */

retryButton.addEventListener("click", loadCandidate);

saveDecisionButton.addEventListener("click", updateDecision);

/* =========================================
   Initialize
========================================= */

document.addEventListener("DOMContentLoaded", async () => {
    await loadCandidate();
    setupNavigation();
});
