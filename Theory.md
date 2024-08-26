## Job
A collection of processor steps to accomplish a task. Controlled by the Job manager and tasks where to execute the actions. 

## Processor steps
Nodes in the processing graph. "processor steps" are executed by "[operators](#operators)". 
![image](https://github.com/user-attachments/assets/137fb57d-fb28-4f2e-9c0a-929b15b5372a)

## Operators
Executes the tasks in the step.

## Connectors
The arrows in the graph. If the query is printed in the CLI using `EXPLAIN` you can see the connector named as `Exchange`
