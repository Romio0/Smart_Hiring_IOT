
/* =====================================
   Smart Hiring - Jobs Management
===================================== */

// Keep true while backend integration is not ready.
const DEMO_MODE = false;

// Demo jobs for frontend testing.
let jobs = [
    {
        job_id: 2001,
        title: "Backend Go Developer",
        location: "Cairo",
        status: "OPEN",
        applications_count: 125
    },
    {
        job_id: 2002,
        title: "Frontend Developer",
        location: "Remote",
        status: "OPEN",
        applications_count: 87
    },
    {
        job_id: 2003,
        title: "Data Engineer",
        location: "Alexandria",
        status: "CLOSED",
        applications_count: 64
    }
];


/* =====================================
   DOM Elements
===================================== */

const jobsTable = document.getElementById("jobs-table");
const jobForm = document.getElementById("job-form");
const jobFormSection = document.getElementById("job-form-section");
const jobsMessage = document.getElementById("jobs-message");
const jobSearch = document.getElementById("job-search");
const jobStatusFilter = document.getElementById("job-status-filter");


/* =====================================
   Show Messages
===================================== */

function showMessage(message) {
    jobsMessage.textContent = message;
}


/* =====================================
   Display Statistics
===================================== */

function displayJobStatistics() {

    const total = jobs.length;

    const open = jobs.filter(
        job => job.status === "OPEN"
    ).length;

    const closed = jobs.filter(
        job => job.status === "CLOSED"
    ).length;

    document.getElementById("total-jobs").textContent = total;
    document.getElementById("open-jobs").textContent = open;
    document.getElementById("closed-jobs").textContent = closed;
}


/* =====================================
   Display Jobs
===================================== */

function displayJobs(jobList) {

    jobsTable.replaceChildren();

    if (jobList.length === 0) {

        const row = document.createElement("tr");
        const cell = document.createElement("td");

        cell.colSpan = 6;
        cell.className = "empty-message";
        cell.textContent = "No jobs found.";

        row.appendChild(cell);
        jobsTable.appendChild(row);

        return;
    }

    jobList.forEach(job => {

        const row = document.createElement("tr");

        const idCell = document.createElement("td");
        const titleCell = document.createElement("td");
        const locationCell = document.createElement("td");
        const statusCell = document.createElement("td");
        const applicationsCell = document.createElement("td");
        const actionsCell = document.createElement("td");

        idCell.textContent = job.job_id;
        titleCell.textContent = job.title;
        locationCell.textContent = job.location || "Not specified";
      applicationsCell.textContent = job.counters?.received ?? job.applications_count ?? 0;

        const statusBadge = document.createElement("span");

        statusBadge.className =
            `job-status ${job.status.toLowerCase()}`;

        statusBadge.textContent = job.status;

        statusCell.appendChild(statusBadge);

        if (job.status === "OPEN") {

            const closeButton = document.createElement("button");

            closeButton.className =
                "action-button close-job-button";

            closeButton.textContent = "Close Job";
            closeButton.dataset.jobId = job.job_id;

            actionsCell.appendChild(closeButton);

        } else {

            const closedLabel = document.createElement("span");

            closedLabel.className = "closed-label";
            closedLabel.textContent = "Closed";

            actionsCell.appendChild(closedLabel);
        }

        row.append(
            idCell,
            titleCell,
            locationCell,
            statusCell,
            applicationsCell,
            actionsCell
        );

        jobsTable.appendChild(row);
    });
}


/* =====================================
   Search and Filter
===================================== */

function filterJobs() {

    const searchValue = jobSearch.value
        .toLowerCase()
        .trim();

    const selectedStatus = jobStatusFilter.value;

    const filteredJobs = jobs.filter(job => {

        const matchesSearch =
            job.title.toLowerCase().includes(searchValue) ||
            String(job.job_id).includes(searchValue);

        const matchesStatus =
            selectedStatus === "ALL" ||
            job.status === selectedStatus;

        return matchesSearch && matchesStatus;
    });

    displayJobs(filteredJobs);
}


/* =====================================
   Create New Job
===================================== */
async function createJob(event) {
    event.preventDefault();

    const isRemote = document.getElementById("job-remote").checked;
    const locationValue = document.getElementById("job-location").value.trim();

    const payload = {
        job_id: Number(document.getElementById("job-id").value),
        title: document.getElementById("job-title").value.trim(),
        description: document.getElementById("job-description").value.trim(),
        location: isRemote ? "Remote" : (locationValue || null),
        remote: isRemote,
        min_years_experience: Number(document.getElementById("job-experience").value),
        min_education: document.getElementById("job-education").value,
        top_n: Number(document.getElementById("job-top-n").value),
        required_skills: document.getElementById("required-skills").value
            .split(",")
            .map(skill => skill.trim())
            .filter(Boolean)
            .map(name => ({ name, weight: 1 })),
        nice_to_have_skills: document.getElementById("nice-skills").value
            .split(",")
            .map(skill => skill.trim())
            .filter(Boolean),
        blind_review: document.getElementById("job-blind-review").checked
    };

    const alreadyExists = jobs.some(job => job.job_id === payload.job_id);
    if (alreadyExists) {
        showMessage("This Job ID already exists.");
        return;
    }

    try {
        showMessage("Creating job...");
        await api.post("/jobs", payload);

        // بنعيد تحميل القائمة من السيرفر عشان نجيب الـ Job كاملة بالـ status والـ counters
        const data = await api.get("/jobs");
        jobs = Array.isArray(data) ? data : (data?.jobs || []);

        jobForm.reset();
        jobFormSection.classList.add("hidden");
        displayJobStatistics();
        filterJobs();
        showMessage("Job created successfully.");
    } catch (error) {
        showMessage(`Failed to create job: ${error.message}`);
    }
}
/* =====================================
   Close Job
===================================== */
async function closeJob(jobId) {
    const confirmed = window.confirm(
        `Are you sure you want to close Job ${jobId}?`
    );
    if (!confirmed) return;

    if (DEMO_MODE) {
        const job = jobs.find(item => item.job_id === jobId);
        if (!job) {
            showMessage("Job not found.");
            return;
        }
        job.status = "CLOSED";
        displayJobStatistics();
        filterJobs();
        showMessage("Job closed successfully (Demo Mode).");
        return;
    }

    try {
        showMessage("Closing job...");
        await api.post(`/jobs/${jobId}/close`, {});

        const job = jobs.find(item => item.job_id === jobId);
        if (job) {
            job.status = "CLOSED";
        }

        displayJobStatistics();
        filterJobs();
        showMessage("Job closed successfully.");
    } catch (error) {
        showMessage(`Failed to close job: ${error.message}`);
    }
}
/* =====================================
   Event Listeners
===================================== */

document
    .getElementById("show-job-form")
    .addEventListener("click", () => {

        jobFormSection.classList.remove("hidden");

        jobFormSection.scrollIntoView({
            behavior: "smooth"
        });
    });


document
    .getElementById("hide-job-form")
    .addEventListener("click", () => {

        jobFormSection.classList.add("hidden");
    });


jobForm.addEventListener("submit", createJob);

jobSearch.addEventListener("input", filterJobs);

jobStatusFilter.addEventListener("change", filterJobs);


// Event delegation for close buttons.
jobsTable.addEventListener("click", event => {

    const button = event.target.closest(".close-job-button");

    if (!button) {
        return;
    }

    closeJob(Number(button.dataset.jobId));
});
/* =====================================
   Initialize Page
===================================== */
async function initializeJobsPage() {
    if (DEMO_MODE) {
        displayJobStatistics();
        displayJobs(jobs);
        return;
    }

    try {
        showMessage("Loading jobs...");
        const data = await api.get("/jobs");

        // بيغطي لو الباك إند رجّع Array مباشرة أو object زي { jobs: [...] }
        jobs = Array.isArray(data) ? data : (data?.jobs || data?.data || []);

        displayJobStatistics();
        displayJobs(jobs);
        showMessage("");
    } catch (error) {
        showMessage(`Failed to load jobs: ${error.message}`);
    }
}

initializeJobsPage();