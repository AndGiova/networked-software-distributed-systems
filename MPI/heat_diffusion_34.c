/*
- Group number: 34
- Group members: Fabio Franzese
                 Andrea Giovanelli
                 Yihang Ji
 */

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <float.h>

// Set DEBUG to 1 to obtain a deterministic matrix and check the correctness of your code
#define DEBUG 0

// Size of the matrix (N x N). It must be a multiple of the number of processes
const int N = 256;

// Number of iterations of the simulation
const int num_iterations = 1000;

// The maximum value is reported every report_every iterations
const int report_every = 10;

// Access the value of matrix A (stored in a linear array, row-major format) in row r and column c.
// It works on any array with rows of N elements (also on a portion of the matrix)
#define val(A, r, c) ((A)[(r) * N + (c)])

// ---------------------------------------------------------------------------------------------
// PROVIDED: do not modify
// ---------------------------------------------------------------------------------------------

static void generate_matrix(double *A) {
    for (int r = 0; r < N; r++) {
        for (int c = 0; c < N; c++) {
            if (DEBUG) {
                val(A, r, c) = (r == N / 2 && c == N / 2) ? 1000.0 : 0.0;
            } else if (r == 0 || r == N - 1 || c == 0 || c == N - 1) {
                val(A, r, c) = 0.0;
            } else {
                val(A, r, c) = (double) (rand() % 100);
            }
        }
    }
}

static void print_max(int iteration, double max, int index) {
    printf("Iteration: %d, max: %.6f, position: (%d, %d)\n", iteration, max, index / N, index % N);
}

// ---------------------------------------------------------------------------------------------

int main(int argc, char **argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (N % size != 0) {
        if (rank == 0) {
            fprintf(stderr, "N (%d) must be a multiple of the number of processes (%d)\n", N, size);
        }
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    int rows_per_proc = N / size;
    int block_size = rows_per_proc * N;

    double *A = NULL;
    if (rank == 0) {
        A = (double *) malloc(N * N * sizeof(double));
        generate_matrix(A);
    }

    size_t local_total_elems = (rows_per_proc + 2) * N;
    double *curr = (double *) calloc(local_total_elems, sizeof(double));
    double *next = (double *) calloc(local_total_elems, sizeof(double));

    MPI_Scatter(A, block_size, MPI_DOUBLE,
                curr + N, block_size, MPI_DOUBLE,
                0, MPI_COMM_WORLD);

    if (rank == 0) {
        free(A);
    }

    memcpy(next, curr, local_total_elems * sizeof(double));

    int up = (rank > 0) ? rank - 1 : MPI_PROC_NULL;
    int down = (rank < size - 1) ? rank + 1 : MPI_PROC_NULL;

    int start_r = (rank == 0) ? 2 : 1;
    int end_r = (rank == size - 1) ? rows_per_proc - 1 : rows_per_proc;

    for (int it = 1; it <= num_iterations; it++) {

        MPI_Sendrecv(curr + N, N, MPI_DOUBLE, up, 0,
                     curr + (rows_per_proc + 1) * N, N, MPI_DOUBLE, down, 0,
                     MPI_COMM_WORLD, MPI_STATUS_IGNORE);

        MPI_Sendrecv(curr + rows_per_proc * N, N, MPI_DOUBLE, down, 1,
                     curr, N, MPI_DOUBLE, up, 1,
                     MPI_COMM_WORLD, MPI_STATUS_IGNORE);

        for (int r = start_r; r <= end_r; r++) {
            for (int c = 1; c < N - 1; c++) {
                val(next, r, c) = 0.25 * (val(curr, r - 1, c) +
                                          val(curr, r + 1, c) +
                                          val(curr, r, c - 1) +
                                          val(curr, r, c + 1));
            }
        }

        double *tmp = curr;
        curr = next;
        next = tmp;

        if (it % report_every == 0) {
            struct {
                double val;
                int index;
            } local_max, global_max;

            local_max.val = -DBL_MAX;
            local_max.index = -1;

            int global_row_offset = rank * rows_per_proc;

            for (int r = 1; r <= rows_per_proc; r++) {
                int global_r = global_row_offset + (r - 1);
                for (int c = 0; c < N; c++) {
                    double v = val(curr, r, c);
                    if (v > local_max.val) {
                        local_max.val = v;
                        local_max.index = global_r * N + c;
                    }
                }
            }

            MPI_Reduce(&local_max, &global_max, 1, MPI_DOUBLE_INT, MPI_MAXLOC, 0, MPI_COMM_WORLD);

            if (rank == 0) {
                print_max(it, global_max.val, global_max.index);
            }
        }
    }

    free(curr);
    free(next);

    MPI_Finalize();
    return 0;
}