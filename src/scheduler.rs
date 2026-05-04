use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::dag::{ComputeDAG, DagTracker, OpKind};
use crate::deque::{StealResult, WorkStealingDeque};
use crate::stats::RunStats;
use crate::tensor::{self, Tensor, TensorStore};

/// Execute a single DAG node: read inputs from the store, compute,
/// write the output back to the store.
fn execute_node(node_id: usize, dag: &ComputeDAG, store: &TensorStore) {
    let node = &dag.nodes[node_id];

    let output = match &node.kind {
        OpKind::Input => {
            // Input nodes are pre-populated. Nothing to compute.
            // (The main function writes random tensors for Input nodes
            //  before the scheduler starts.)
            return;
        }
        OpKind::MatMul => {
            let a = store.read(node.deps[0]);
            let b = store.read(node.deps[1]);
            tensor::matmul(&a, &b)
        }
        OpKind::ElemAdd => {
            let a = store.read(node.deps[0]);
            let b = store.read(node.deps[1]);
            tensor::elem_add(&a, &b)
        }
        OpKind::ReLU => {
            let a = store.read(node.deps[0]);
            tensor::relu(&a)
        }
        OpKind::Softmax => {
            let a = store.read(node.deps[0]);
            tensor::softmax(&a)
        }
        OpKind::Transpose => {
            let a = store.read(node.deps[0]);
            tensor::transpose(&a)
        }
        OpKind::Concat { axis } => {
            let a = store.read(node.deps[0]);
            let b = store.read(node.deps[1]);
            tensor::concat(&a, &b, *axis)
        }
        OpKind::LayerNorm => {
            let a = store.read(node.deps[0]);
            tensor::layer_norm(&a)
        }
    };

    store.write(node_id, output);
}

/// Execute the DAG sequentially (single-threaded, topological order).
///
/// This serves as the **reference implementation** for correctness
/// validation. Students should ensure their parallel scheduler
/// produces the same final outputs.
pub fn execute_sequential(dag: &ComputeDAG, store: &TensorStore) -> Duration {
    let tracker = DagTracker::new(dag);
    let start = Instant::now();

    // Simple BFS-like topological execution.
    let mut ready: Vec<usize> = tracker.get_ready_nodes();

    while !ready.is_empty() {
        let mut next_ready = Vec::new();
        for node_id in ready {
            execute_node(node_id, dag, store);
            let newly_ready = tracker.mark_complete(node_id);
            next_ready.extend(newly_ready);
        }
        ready = next_ready;
    }

    assert!(tracker.all_complete(), "Sequential execution did not complete all nodes");
    start.elapsed()
}

/// The work-stealing DAG scheduler.
pub struct Scheduler {
    num_workers: usize,
}

impl Scheduler {
    pub fn new(num_workers: usize) -> Self {
        assert!(num_workers > 0);
        Self { num_workers }
    }

    /// Execute the DAG using work-stealing parallelism.
    ///
    /// Returns execution statistics.
    pub fn run(&self, dag: &ComputeDAG, store: &TensorStore) -> RunStats {
        let num_workers = self.num_workers;
        let tracker = Arc::new(DagTracker::new(dag));

        // TODO: Implement the work-stealing scheduler.
        //
        // HIGH-LEVEL STEPS:
        //
        // 1. Create one WorkStealingDeque<usize> per worker (storing node IDs).
        //    Wrap them in Arc so all threads can access all deques.
        //
        //    let deques: Vec<Arc<WorkStealingDeque<usize>>> = (0..num_workers)
        //        .map(|_| Arc::new(WorkStealingDeque::new()))
        //        .collect();
        //
        // 2. Seed initial ready nodes (round-robin across workers):
        //
        //    let ready = tracker.get_ready_nodes();
        //    for (i, node_id) in ready.into_iter().enumerate() {
        //        deques[i % num_workers].push(node_id);
        //    }
        //
        // 3. Spawn `num_workers` threads. Each worker runs a loop:
        //
        //    loop {
        //        // Try local pop first (fast path).
        //        let task = my_deque.pop();
        
        //        // If no local task, try stealing from a random victim.
        //        let task = task.or_else(|| {
        //            for _ in 0..num_workers {
        //                let victim = random victim (not self);
        //                match deques[victim].steal() {
        //                    StealResult::Success(t) => {
        //                        steals += 1;
        //                        return Some(t);
        //                    }
        //                    StealResult::Conflict => continue, // retry
        //                    StealResult::Empty => continue,    // try next
        //                }
        //            }
        //            None
        //        });
        
        //        match task {
        //            Some(node_id) => {
        //                // 1.Execute the node.
        //                execute_node(node_id, dag, store);
        //                // 2. increment task_done
                          //code
        
        //                // 3 Mark complete 
        //                let newly_ready = tracker.mark_complete(node_id);
                          // 4. and newly-ready successors.
                        //code
        //                //5. Reset backoff.
        //                backoff = MIN_BACKOFF;
        //            }
        //            None => {
        //                //6. check if there is nothing to do(all task completed). break the loop
                          //code
        //                //7. Exponential backoff.
        //                std::thread::sleep(backoff);
        //                backoff = (backoff * 2).min(MAX_BACKOFF);
        //                idle_time += backoff;
        //            }
        //        }
        //    }
        //
        // 4. Join all workers. Collect per-worker stats.
        //
        // 5. Build and return RunStats.

        let start = Instant::now();

        // --- YOUR CODE HERE ---

        let total_time = start.elapsed();

        // Placeholder: return empty stats.
        // Replace with actual collected data.
        let mut stats = RunStats::new(dag.name.clone(), num_workers);
        stats.total_time = total_time;
        stats.total_tasks = dag.nodes.len();
        stats

        // --- END YOUR CODE ---
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::{build_diamond_dag, build_wide_fan_dag, build_transformer_layer_dag};

    /// Helper: initialize Input nodes with random tensors.
    fn init_inputs(dag: &ComputeDAG, store: &TensorStore) {
        for node in &dag.nodes {
            if matches!(node.kind, OpKind::Input) {
                let (rows, cols) = node.output_shape;
                store.write(node.id, Tensor::random(rows, cols));
            }
        }
    }

    /// Helper: get the ID of the last node in the DAG (the final output).
    fn last_node(dag: &ComputeDAG) -> usize {
        dag.nodes.len() - 1
    }

    /// Verify that parallel execution matches sequential execution.
    fn verify_correctness(dag: &ComputeDAG, num_workers: usize) {
        // Sequential run.
        let store_seq = TensorStore::new(dag.nodes.len());
        init_inputs(dag, &store_seq);
        execute_sequential(dag, &store_seq);
        let expected = store_seq.read(last_node(dag));

        // Parallel run (re-use same inputs).
        let store_par = TensorStore::new(dag.nodes.len());
        // Copy inputs from sequential store.
        for node in &dag.nodes {
            if matches!(node.kind, OpKind::Input) {
                store_par.write(node.id, store_seq.read(node.id));
            }
        }

        let scheduler = Scheduler::new(num_workers);
        scheduler.run(dag, &store_par);
        let actual = store_par.read(last_node(dag));

        // Compare outputs (allowing small floating-point differences).
        assert_eq!(expected.rows, actual.rows);
        assert_eq!(expected.cols, actual.cols);
        for i in 0..expected.data.len() {
            let diff = (expected.data[i] - actual.data[i]).abs();
            assert!(
                diff < 1e-4,
                "Output mismatch at index {}: expected {}, got {} (diff={})",
                i, expected.data[i], actual.data[i], diff
            );
        }
    }

    #[test]
    fn test_diamond_correctness() {
        let dag = build_diamond_dag(16, 16);
        verify_correctness(&dag, 2);
        verify_correctness(&dag, 4);
    }

    #[test]
    fn test_wide_fan_correctness() {
        let dag = build_wide_fan_dag(8, 16, 16);
        verify_correctness(&dag, 2);
        verify_correctness(&dag, 4);
    }

    #[test]
    fn test_transformer_correctness() {
        let dag = build_transformer_layer_dag(8, 16);
        verify_correctness(&dag, 2);
        verify_correctness(&dag, 4);
    }
}
