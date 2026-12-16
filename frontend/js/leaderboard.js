
const PAGE_SIZE = 20;

let currentPage = 0;
let currentEntries = [];
let isLoading = false;

const elements = {
    jobId: document.getElementById("jobIdInput"),
    loadButton: document.getElementById("loadLeaderboardBtn"),
    applyFiltersButton: document.getElementById("applyFiltersBtn"),
    decision: document.getElementById("decisionFilter"),
    minScore: document.getElementById("minScoreFilter"),
    skill: document.getElementById("skillFilter"),
    includeKnockedOut: document.getElementById("includeKnockedOut"),
    body: document.getElementById("leaderboardBody"),
    message: document.getElementById("leaderboardMessage"),
    totalReceived: document.getElementById("totalReceived"),
    totalScored: document.getElementById("totalScored"),
    totalRanked: document.getElementById("totalRanked"),
    jobVersion: document.getElementById("jobVersion"),
    subtitle: document.getElementById("rankingSubtitle"),
    paginationInfo: document.getElementById("paginationInfo"),
    previousButton: document.getElementById("previousPageBtn"),
    nextButton: document.getElementById("nextPageBtn")
};

function escapeHTML(value) {
    return String(value ?? "").replace(/[&<>"']/g, character => {
        const entities = {
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#039;"
        };

        return entities[character];
    });
}

function showMessage(message, type = "info") {
    elements.message.textContent = message;
    elements.message.className = `leaderboard-message ${type}`;
    elements.message.hidden = false;
}

function hideMessage() {
    elements.message.hidden = true;
    elements.message.textContent = "";
}

function setLoading(loading) {
    isLoading = loading;

    elements.loadButton.disabled = loading;
    elements.applyFiltersButton.disabled = loading;

    elements.loadButton.textContent = loading
        ? "Loading..."
        : "Load Leaderboard";
}

function getJobId() {
    const jobId = Number(elements.jobId.value);

    if (!Number.isInteger(jobId) || jobId <= 0) {
        throw new Error("Please enter a valid Job ID.");
    }

    return jobId;
}

function getFilters() {
    const minScore = Number(elements.minScore.value);

    if (!Number.isFinite(minScore) || minScore < 0 || minScore > 100) {
        throw new Error("Minimum score must be between 0 and 100.");
    }

    return {
        decision: elements.decision.value,
        minScore,
        skill: elements.skill.value.trim(),
        includeKnockedOut: elements.includeKnockedOut.checked
    };
}

function buildLeaderboardURL(jobId, filters) {
    const params = new URLSearchParams();

    params.set("limit", String(PAGE_SIZE));
    params.set("offset", String(currentPage * PAGE_SIZE));
    params.set("min_score", String(filters.minScore));
    params.set("decision", filters.decision);
    params.set("include_knocked_out", String(filters.includeKnockedOut));
    params.set("include", "breakdown");

    if (filters.skill) {
        params.set("skill", filters.skill);
    }

    return `/jobs/${encodeURIComponent(jobId)}/leaderboard?${params.toString()}`;
}

function formatNumber(value) {
    if (value === null || value === undefined) {
        return "—";
    }

    return Number(value).toLocaleString();
}

function formatScore(score) {
    if (score === null || score === undefined) {
        return "—";
    }

    return `${Number(score).toFixed(2)}%`;
}

function formatDecision(decision) {
    return String(decision || "NEW").toLowerCase();
}

function renderStats(data) {
    elements.totalReceived.textContent = formatNumber(data.total_received);
    elements.totalScored.textContent = formatNumber(data.total_scored);
    elements.totalRanked.textContent = formatNumber(data.total_ranked);
    elements.jobVersion.textContent = formatNumber(data.job_version);
}

function renderSkills(skills, type) {
    if (!Array.isArray(skills) || skills.length === 0) {
        return '<p>None available.</p>';
    }

    return `
        <div class="skill-list">
            ${skills.map(skill => `
                <span class="skill-chip ${type}">
                    ${escapeHTML(skill)}
                </span>
            `).join("")}
        </div>
    `;
}

function renderBreakdown(breakdown) {
    if (!breakdown || typeof breakdown !== "object") {
        return "<p>Breakdown is not available.</p>";
    }

    return Object.entries(breakdown).map(([key, value]) => {
        const percentage = Number(value) * 100;

        return `
            <div class="breakdown-item">
                <span>${escapeHTML(key.replaceAll("_", " "))}</span>
                <strong>${percentage.toFixed(1)}%</strong>
            </div>
        `;
    }).join("");
}

function renderEntryDetails(entry, index) {
    const applicationId = escapeHTML(entry.application_id);
    const jobId = encodeURIComponent(getJobId());

    const candidateURL =
        `candidate.html?application_id=${encodeURIComponent(entry.application_id)}&job_id=${jobId}`;

    return `
        <tr class="entry-details-row" id="details-${index}" hidden>
            <td colspan="6">
                <div class="entry-details">
                    <div class="detail-group">
                        <h4>Matched Skills</h4>
                        ${renderSkills(entry.matched_skills, "matched")}
                    </div>

                    <div class="detail-group">
                        <h4>Missing Skills</h4>
                        ${renderSkills(entry.missing_skills, "missing")}
                    </div>

                    <div class="detail-group">
                        <h4>Score Breakdown</h4>
                        ${renderBreakdown(entry.breakdown)}
                    </div>
                </div>

                <a class="view-candidate-link" href="${candidateURL}">
                    Open Candidate Profile →
                </a>
            </td>
        </tr>
    `;
}

function renderEntries(entries) {
    currentEntries = Array.isArray(entries) ? entries : [];

    if (currentEntries.length === 0) {
        elements.body.innerHTML = `
            <tr>
                <td colspan="6" class="table-placeholder">
                    No candidates found with these filters.
                </td>
            </tr>
        `;
        return;
    }

    elements.body.innerHTML = currentEntries.map((entry, index) => {
        const rank = entry.rank;
        const isTopRank = rank !== null && rank !== undefined && rank <= 3;
        const decision = formatDecision(entry.decision);

        return `
            <tr>
                <td>
                    <span class="rank-number ${isTopRank ? "top-rank" : ""}">
                        ${rank ?? "—"}
                    </span>
                </td>

                <td>
                    <span class="candidate-name">
                        ${escapeHTML(entry.name || "Unknown Candidate")}
                    </span>
                    <span class="candidate-id">
                        ${escapeHTML(entry.application_id)}
                    </span>
                </td>

                <td>
                    <span class="score-value">
                        ${formatScore(entry.score)}
                    </span>
                </td>

                <td>
                    <span class="decision-badge decision-${escapeHTML(decision)}">
                        ${escapeHTML(decision)}
                    </span>
                </td>

                <td>
                    ${formatNumber(entry.scored_version)}
                </td>

                <td>
                    <button
                        class="details-button"
                        type="button"
                        data-details-index="${index}"
                    >
                        View Details
                    </button>
                </td>
            </tr>

            ${renderEntryDetails(entry, index)}
        `;
    }).join("");
}

function updatePagination(entries) {
    const pageNumber = currentPage + 1;

    elements.paginationInfo.textContent = `Page ${pageNumber}`;

    elements.previousButton.disabled = currentPage === 0;

    // The API does not return a filtered-result count.
    // A full page means there may be another page.
    elements.nextButton.disabled = entries.length < PAGE_SIZE;
}

async function loadLeaderboard() {
    if (isLoading) return;

    hideMessage();

    let jobId;
    let filters;

    try {
        jobId = getJobId();
        filters = getFilters();
    } catch (error) {
        showMessage(error.message, "error");
        return;
    }

    setLoading(true);

    elements.body.innerHTML = `
        <tr>
            <td colspan="6" class="table-placeholder">
                Loading leaderboard...
            </td>
        </tr>
    `;

    try {
        const endpoint = buildLeaderboardURL(jobId, filters);
        const data = await api.get(endpoint);

        if (!data || !Array.isArray(data.entries)) {
            throw new Error("The server returned an invalid leaderboard response.");
        }

        renderStats(data);
        renderEntries(data.entries);
        updatePagination(data.entries);

        elements.subtitle.textContent =
            `Showing ${data.entries.length} candidates for Job #${data.job_id}.`;

        const generatedAt = data.generated_at
            ? new Date(data.generated_at).toLocaleString()
            : null;

        if (generatedAt) {
            elements.subtitle.textContent += ` Updated: ${generatedAt}`;
        }

    } catch (error) {
        console.error("Leaderboard loading error:", error);

        elements.body.innerHTML = `
            <tr>
                <td colspan="6" class="table-placeholder">
                    Could not load leaderboard.
                </td>
            </tr>
        `;

        elements.previousButton.disabled = true;
        elements.nextButton.disabled = true;

        showMessage(
            error.message || "Something went wrong while loading the leaderboard.",
            "error"
        );
    } finally {
        setLoading(false);
    }
}

function toggleEntryDetails(index) {
    const detailsRow = document.getElementById(`details-${index}`);

    if (!detailsRow) return;

    detailsRow.hidden = !detailsRow.hidden;
}

function setupEventListeners() {
    elements.loadButton.addEventListener("click", () => {
        currentPage = 0;
        loadLeaderboard();
    });

    elements.applyFiltersButton.addEventListener("click", () => {
        currentPage = 0;
        loadLeaderboard();
    });

    elements.previousButton.addEventListener("click", () => {
        if (currentPage > 0) {
            currentPage--;
            loadLeaderboard();
        }
    });

    elements.nextButton.addEventListener("click", () => {
        if (currentEntries.length === PAGE_SIZE) {
            currentPage++;
            loadLeaderboard();
        }
    });

    elements.body.addEventListener("click", event => {
        const button = event.target.closest("[data-details-index]");

        if (!button) return;

        const index = Number(button.dataset.detailsIndex);
        toggleEntryDetails(index);
    });

    elements.jobId.addEventListener("keydown", event => {
        if (event.key === "Enter") {
            currentPage = 0;
            loadLeaderboard();
        }
    });
}

function initializeLeaderboard() {
    const params = new URLSearchParams(window.location.search);
    const jobIdFromURL = params.get("job_id");

    if (jobIdFromURL) {
        elements.jobId.value = jobIdFromURL;
    }

    setupEventListeners();
    loadLeaderboard();
}

document.addEventListener("DOMContentLoaded", initializeLeaderboard);
