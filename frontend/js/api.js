
/* =================================
   Smart Hiring - API Service
================================= */

// Backend API URL
const API_BASE_URL = "http://localhost:8000/api/v1";


/* =================================
   General API Request
================================= */

async function apiRequest(endpoint, options = {}) {

    try {

        const response = await fetch(
            `${API_BASE_URL}${endpoint}`,
            {
                ...options,

                headers: {
                    "Accept": "application/json",

                    ...(options.body
                        ? { "Content-Type": "application/json" }
                        : {}),

                    ...options.headers
                }
            }
        );

        // Handle empty responses
        if (response.status === 204) {
            return null;
        }

        // Read response
        const data = await response.json().catch(() => null);

        // Handle API errors
        if (!response.ok) {

            const message =
                data?.message ||
                data?.error ||
                `Request failed: ${response.status}`;

            throw new Error(message);
        }

        return data;

    } catch (error) {

        console.error("API Request Error:", error);

        throw error;
    }
}


/* =================================
   HTTP Methods
================================= */

const api = {

    // GET request
    get(endpoint) {
        return apiRequest(endpoint, {
            method: "GET"
        });
    },

    // POST request
    post(endpoint, body) {
        return apiRequest(endpoint, {
            method: "POST",
            body: JSON.stringify(body)
        });
    },

    // PATCH request
    patch(endpoint, body) {
        return apiRequest(endpoint, {
            method: "PATCH",
            body: JSON.stringify(body)
        });
    },

    // PUT request
    put(endpoint, body) {
        return apiRequest(endpoint, {
            method: "PUT",
            body: JSON.stringify(body)
        });
    },

    // DELETE request
    delete(endpoint) {
        return apiRequest(endpoint, {
            method: "DELETE"
        });
    }
};


/* =================================
   Health Check
================================= */

async function checkBackendHealth() {

    return await api.get("/health");
}
