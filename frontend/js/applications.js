
/* =========================================
   Smart Hiring - Applications Management
========================================= */

const PAGE_SIZE = 50;

const params = new URLSearchParams(window.location.search);
const jobId = params.get("job_id") || "2001";

let currentPage = 0;
let totalApplications = 0;
let selectedApplicationId = null;

/* DOM Elements */
const applicationsTable = document.getElementById("applications-table");
const totalElement = document.getElementById("total-applications");
const showingElement = document.getElementById("showing-applications");
const jobIdElement = document.getElementById("current-job-id");
const resultsMessage = document.getElementById("results-message");
const errorElement = document.getElementById("applications-error");

const detailsSection = document.getElementById("candidate-details");
const detailsContent = document.getElementById("details-content");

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

function formatStatus(value) {
    return String(value || "UNKNOWN").toUpperCase();
}

function statusClass(value) {
    return String(value || "").toLowerCase();
}

function showError(message) {
    errorElement.textContent = message;
    errorElement.classList.remove("hidden");
}

function clearError() {
    errorElement.textContent = "";
    errorElement.classList.add("hidden");
}

/* =========================================
   Build API Filters
========================================= */

function buildFilters() {
    const query = new URLSearchParams();

    const search = document.getElementById("search-input").value.trim();
    const decision = document.getElementById("decision-filter").value;
    const processing = document.getElementById("processing-filter").value;
    const minScore = document.getElementById("min-score").value;
    const skill = document.getElementById("skill-filter").value.trim();
    const knockedOut = document.getElementById("knocked-out-filter").value;
    const sort = document.getElementById("sort-filter").value;

    query.set("limit", PAGE_SIZE);
    query.set("offset", currentPage * PAGE_SIZE);
    query.set("sort", sort);

    if (search) query.set("q", search);
    if (decision !== "all") query.set("decision", decision);
    if (processing !== "all") query.set("processing_status", processing);
    if (minScore !== "") query.set("min_score", minScore);
    if (skill) query.set("skill", skill);
    if (knockedOut !== "all") query.set("knocked_out", knockedOut);

    return query.toString();
}

/* =========================================
   Load Applications
========================================= */

async function loadApplications() {
    clearError();

    applicationsTable.innerHTML = `
        <tr>
            <td colspan="8" class="empty-cell">
                Loading applications...
            </td>
        </tr>
    `;

    resultsMessage.textContent = "Loading...";

    try {
        const query = buildFilters();

        const data = await api.get(
            `/jobs/${encodeURIComponent(jobId)}/applications?${query}`
        );

        const applications = data.applications || [];

        totalApplications = Number(data.total || 0);

        totalElement.textContent = totalApplications;
        showingElement.textContent = applications.length;
        jobIdElement.textContent = jobId;

        renderApplications(applications);

        resultsMessage.textContent =
            `${applications.length} applications on this page`;

        updatePagination();

    } catch (error) {
        applicationsTable.innerHTML = `
            <tr>
                <td colspan="8" class="empty-cell">
                    Could not load applications.
                </td>
            </tr>
        `;

        resultsMessage.textContent = "Failed to load";

        showError(
            error.message ||
            "Unable to connect to the backend."
        );
    }
}

/* =========================================
   Render Applications Table
========================================= */

function renderApplications(applications) {
    if (applications.length === 0) {
        applicationsTable.innerHTML = `
            <tr>
                <td colspan="8" class="empty-cell">
                    No applications found.
                </td>
            </tr>
        `;
        return;
    }

    applicationsTable.innerHTML = applications.map(application => {
        const candidate = application.candidate || {};

        const processing = statusClass(application.processing_status);
        const decision = statusClass(application.decision);

        const score = application.score == null
            ? "Pending"
            : `${application.score}`;

        const rank = application.rank == null
            ? "-"
            : application.rank;

        return `
            <tr>
                <td>
                    <span class="candidate-name">
                        ${formatValue(candidate.name)}
                    </span>
                    <span class="candidate-email">
                        ${formatValue(candidate.email)}
                    </span>
                </td>

                <td>
                    ${formatValue(application.years_experience)}
                    ${application.years_experience != null ? "years" : ""}
                </td>

                <td>${formatValue(application.education)}</td>

                <td>
                    <span class="score-value">${score}</span>
                </td>

                <td>${rank}</td>

                <td>
                    <span class="status-badge status-${escapeHTML(processing)}">
                        ${formatStatus(application.processing_status)}
                    </span>
                </td>

                <td>
                    <span class="status-badge decision-${escapeHTML(decision)}">
                        ${formatStatus(application.decision)}
                    </span>
                </td>

                <td>
                    <button
                        class="view-button"
                        data-id="${escapeHTML(application.application_id)}"
                    >
                        View
                    </button>
                </td>
            </tr>
        `;
    }).join("");
}

/* =========================================
   Pagination
========================================= */

function updatePagination() {
    const previousButton = document.getElementById("previous-page");
    const nextButton = document.getElementById("next-page");

    const totalPages = Math.max(
        1,
        Math.ceil(totalApplications / PAGE_SIZE)
    );

    document.getElementById("page-info").textContent =
        `Page ${currentPage + 1} of ${totalPages}`;

    previousButton.disabled = currentPage === 0;

    nextButton.disabled =
        currentPage + 1 >= totalPages;
}

/* =========================================
   Candidate Details
========================================= */

async function loadCandidateDetails(applicationId) {
    clearError();

    selectedApplicationId = applicationId;

    detailsSection.classList.remove("hidden");

    detailsContent.innerHTML = "Loading candidate details...";

    document.getElementById("decision-message").textContent = "";

    try {
        const application = await api.get(
            `/applications/${encodeURIComponent(applicationId)}`
        );

        renderCandidateDetails(application);

        document.getElementById("new-decision").value =
            application.decision || "NEW";

        detailsSection.scrollIntoView({
            behavior: "smooth",
            block: "start"
        });

    } catch (error) {
        detailsContent.textContent =
            error.message || "Could not load candidate details.";
    }
}

/* =========================================
   Render Candidate Details
========================================= */

function renderCandidateDetails(application) {
    const candidate = application.candidate || {};
    const breakdown = application.breakdown || {};

    const matchedSkills = application.matched_skills || [];
    const missingSkills = application.missing_skills || [];

    const matchedHTML = matchedSkills.length
        ? matchedSkills.map(skill =>
            `<span class="skill-tag">${formatValue(skill)}</span>`
        ).join("")
        : "None";

    const missingHTML = missingSkills.length
        ? missingSkills.map(skill =>
            `<span class="skill-tag missing">${formatValue(skill)}</span>`
        ).join("")
        : "None";

    const breakdownHTML = Object.entries(breakdown).length
        ? Object.entries(breakdown).map(([key, value]) => `
            <div class="detail-item">
                <span>${formatValue(key.replaceAll("_", " "))}</span>
                <strong>${formatValue(value)}</strong>
            </div>
        `).join("")
        : `
            <div class="detail-item">
                <span>Score Breakdown</span>
                <strong>Not available yet</strong>
            </div>
        `;

    detailsContent.innerHTML = `
        <div class="details-grid">

            <div class="detail-item">
                <span>Candidate Name</span>
                <strong>${formatValue(candidate.name)}</strong>
            </div>

            <div class="detail-item">
                <span>Email</span>
                <strong>${formatValue(candidate.email)}</strong>
            </div>

            <div class="detail-item">
                <span>Phone</span>
                <strong>${formatValue(candidate.phone)}</strong>
            </div>

            <div class="detail-item">
                <span>Location</span>
                <strong>${formatValue(candidate.location)}</strong>
            </div>

            <div class="detail-item">
                <span>Experience</span>
                <strong>
                    ${formatValue(application.years_experience)}
                    ${application.years_experience != null ? "years" : ""}
                </strong>
            </div>

            <div class="detail-item">
                <span>Education</span>
                <strong>${formatValue(application.education)}</strong>
            </div>

            <div class="detail-item">
                <span>Score</span>
                <strong>${formatValue(application.score)}</strong>
            </div>

            <div class="detail-item">
                <span>Current Rank</span>
                <strong>${formatValue(application.rank)}</strong>
            </div>

            <div class="detail-item">
                <span>Processing Status</span>
                <strong>${formatStatus(application.processing_status)}</strong>
            </div>

            <div class="detail-item">
                <span>Knocked Out</span>
                <strong>${application.knocked_out ? "Yes" : "No"}</strong>
            </div>

        </div>

        <h3>Score Breakdown</h3>

        <div class="details-grid">
            ${breakdownHTML}
        </div>

        <h3>Matched Skills</h3>

        <div class="skills-list">
            ${matchedHTML}
        </div>

        <h3>Missing Skills</h3>

        <div class="skills-list">
            ${missingHTML}
        </div>

        <h3>All Candidate Skills</h3>

        <div class="skills-list">
            ${(application.skills || []).length
                ? application.skills.map(skill =>
                    `<span class="skill-tag">${formatValue(skill)}</span>`
                ).join("")
                : "No skills available"
            }
        </div>
    `;
}

/* =========================================
   Update Recruiter Decision
========================================= */

async function updateDecision() {
    if (!selectedApplicationId) {
        return;
    }

    const decision = document.getElementById("new-decision").value;
    const message = document.getElementById("decision-message");
    const saveButton = document.getElementById("save-decision");

    message.textContent = "Saving decision...";
    saveButton.disabled = true;

    try {
        await api.patch(
            `/applications/${encodeURIComponent(selectedApplicationId)}/decision`,
            { decision }
        );

        message.textContent = "Decision updated successfully.";

        await loadApplications();
        await loadCandidateDetails(selectedApplicationId);

    } catch (error) {
        message.textContent =
            error.message || "Failed to update decision.";

    } finally {
        saveButton.disabled = false;
    }
}

/* =========================================
   Event Listeners
========================================= */

document.getElementById("apply-filters").addEventListener("click", () => {
    currentPage = 0;
    loadApplications();
});

document.getElementById("reset-filters").addEventListener("click", () => {
    document.getElementById("search-input").value = "";
    document.getElementById("decision-filter").value = "all";
    document.getElementById("processing-filter").value = "all";
    document.getElementById("min-score").value = "0";
    document.getElementById("skill-filter").value = "";
    document.getElementById("knocked-out-filter").value = "all";
    document.getElementById("sort-filter").value = "score";

    currentPage = 0;
    loadApplications();
});

document.getElementById("previous-page").addEventListener("click", () => {
    if (currentPage > 0) {
        currentPage--;
        loadApplications();
    }
});

document.getElementById("next-page").addEventListener("click", () => {
    if ((currentPage + 1) * PAGE_SIZE < totalApplications) {
        currentPage++;
        loadApplications();
    }
});

applicationsTable.addEventListener("click", event => {
    const button = event.target.closest(".view-button");

    if (button) {
        loadCandidateDetails(button.dataset.id);
    }
});

document.getElementById("close-details").addEventListener("click", () => {
    detailsSection.classList.add("hidden");
    selectedApplicationId = null;
});

document.getElementById("save-decision").addEventListener("click", updateDecision);

/* =========================================
   Initialize Page
========================================= */

document.addEventListener("DOMContentLoaded", () => {
    jobIdElement.textContent = jobId;
    loadApplications();
});
