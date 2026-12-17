
// Temporary API response for testing
const dashboardData = {
    job_id: 2001,
    total_received: 12873,
    total_scored: 12850,
    total_ranked: 12438,

    entries: [
        {
            rank: 1,
            application_id: "run1-2001-009311",
            name: "Mona Fathy",
            score: 96.0,
            decision: "NEW"
        },
        {
            rank: 2,
            application_id: "run1-2001-000977",
            name: "Karim Nabil",
            score: 95.5,
            decision: "SHORTLISTED"
        },
        {
            rank: 3,
            application_id: "run1-2001-004120",
            name: "Lina Samir",
            score: 95.5,
            decision: "NEW"
        }
    ]
};


// Display statistics
function displayStatistics(data) {

    document.getElementById("total-received").textContent =
        data.total_received.toLocaleString();

    document.getElementById("total-scored").textContent =
        data.total_scored.toLocaleString();

    document.getElementById("total-ranked").textContent =
        data.total_ranked.toLocaleString();
}


// Display candidates

function displayCandidates(candidateList) {

    const tableBody = document.getElementById("candidates-table");

    tableBody.replaceChildren();

    if (candidateList.length === 0) {
        const row = document.createElement("tr");
        const cell = document.createElement("td");

        cell.colSpan = 4;
        cell.textContent = "No candidates found.";
        cell.style.textAlign = "center";

        row.appendChild(cell);
        tableBody.appendChild(row);

        return;
    }

    candidateList.forEach(candidate => {

        const row = document.createElement("tr");

        const rankCell = document.createElement("td");
        const nameCell = document.createElement("td");
        const scoreCell = document.createElement("td");
        const decisionCell = document.createElement("td");

        rankCell.textContent = candidate.rank;
        nameCell.textContent = candidate.name;
        scoreCell.textContent = candidate.score;
        decisionCell.textContent = candidate.decision;

        row.append(
            rankCell,
            nameCell,
            scoreCell,
            decisionCell
        );

        tableBody.appendChild(row);
    });
}

function filterCandidates() {

    const searchValue = document
        .getElementById("candidate-search")
        .value
        .toLowerCase()
        .trim();

    const selectedDecision = document
        .getElementById("decision-filter")
        .value;

    const filteredCandidates = dashboardData.entries.filter(candidate => {

        const matchesSearch =
            candidate.name.toLowerCase().includes(searchValue) ||
            candidate.application_id.toLowerCase().includes(searchValue);

        const matchesDecision =
            selectedDecision === "ALL" ||
            candidate.decision === selectedDecision;

        return matchesSearch && matchesDecision;
    });

    displayCandidates(filteredCandidates);
}


// Initialize dashboard

function initializeDashboard() {

    displayStatistics(dashboardData);

    displayCandidates(dashboardData.entries);

    document
        .getElementById("candidate-search")
        .addEventListener("input", filterCandidates);

    document
        .getElementById("decision-filter")
        .addEventListener("change", filterCandidates);
}

initializeDashboard();
