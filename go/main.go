package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"
)

type Task struct{ ID, Value int }
type Result struct {
	ID     int
	Status string
	Value  int
}

// A channel provides synchronized task transfer without an explicit queue lock.
type TaskQueue struct{ tasks chan Task }

func (q TaskQueue) addTask(t Task)        { q.tasks <- t }
func (q TaskQueue) getTask() (Task, bool) { t, ok := <-q.tasks; return t, ok }

func process(t Task) (int, error) {
	time.Sleep(80 * time.Millisecond)
	if t.Value < 0 {
		return 0, errors.New("negative input")
	}
	return t.Value * t.Value, nil
}

func worker(id int, q TaskQueue, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()
	defer log.Printf("Worker %d finished", id)
	log.Printf("Worker %d started", id)
	for {
		task, ok := q.getTask()
		if !ok {
			return
		}
		value, err := process(task)
		if err != nil {
			log.Printf("Worker %d task %d error: %v", id, task.ID, err)
			results <- Result{task.ID, "ERROR", 0}
			continue
		}
		results <- Result{task.ID, "OK", value}
		log.Printf("Worker %d completed task %d", id, task.ID)
	}
}

func save(path string, results []Result) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
	}()
	w := csv.NewWriter(f)
	if err = w.Write([]string{"id", "status", "value"}); err != nil {
		return err
	}
	for _, r := range results {
		if err = w.Write([]string{strconv.Itoa(r.ID), r.Status, strconv.Itoa(r.Value)}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func main() {
	log.SetFlags(0)
	output, injectError := "results.csv", false
	for _, arg := range os.Args[1:] {
		if arg == "--error" {
			injectError = true
		} else {
			output = arg
		}
	}
	q := TaskQueue{make(chan Task, 12)}
	for i := 1; i <= 12; i++ {
		value := i
		if injectError && i == 5 {
			value = -1
		}
		q.addTask(Task{i, value})
	}
	close(q.tasks)
	results := make(chan Result)
	var wg sync.WaitGroup
	for i := 1; i <= 3; i++ {
		wg.Add(1)
		go worker(i, q, results, &wg)
	}
	// Only the coordinator closes the result channel, after every worker exits.
	go func() { wg.Wait(); close(results) }()
	var collected []Result
	for r := range results {
		collected = append(collected, r)
	}
	sort.Slice(collected, func(i, j int) bool { return collected[i].ID < collected[j].ID })
	unique := make(map[int]bool)
	failures := 0
	for _, r := range collected {
		unique[r.ID] = true
		if r.Status != "OK" {
			failures++
		}
	}
	fmt.Printf("Results=%d Unique=%d Errors=%d\n", len(collected), len(unique), failures)
	if len(collected) != 12 || len(unique) != 12 {
		log.Print("Incomplete or duplicate results")
		return
	}
	if err := save(output, collected); err != nil {
		log.Printf("File I/O error: %v", err)
		return
	}
	fmt.Println("Saved", output)
}
