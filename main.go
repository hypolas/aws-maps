package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/apigateway"
	"github.com/aws/aws-sdk-go-v2/service/apigatewayv2"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	elbv2 "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type ServiceNode struct {
	ARN          string            `json:"arn"`
	Name         string            `json:"name"`
	ServiceType  string            `json:"service_type"`
	Tags         map[string]string `json:"tags"`
	Connections  []string          `json:"connections"`
}

type ServiceMap struct {
	Nodes       map[string]*ServiceNode `json:"nodes"`
	Connections []Connection            `json:"connections"`
}

type Connection struct {
	Source       string `json:"source"`
	Target       string `json:"target"`
	RelationType string `json:"relation_type"`
}

func main() {
	ctx := context.Background()

	// Charger la configuration AWS
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatalf("Impossible de charger la configuration AWS: %v", err)
	}

	serviceMap := &ServiceMap{
		Nodes:       make(map[string]*ServiceNode),
		Connections: []Connection{},
	}

	fmt.Println("=== Analyse des services AWS et de leurs interconnexions ===\n")

	// 1. Récupérer toutes les ressources
	fmt.Println("Étape 1: Récupération de toutes les ressources...")
	resources := getAllResources(ctx, cfg)
	fmt.Printf("✓ %d ressources trouvées\n\n", len(resources))

	// 2. Créer les nœuds
	fmt.Println("Étape 2: Création des nœuds de services...")
	for _, resource := range resources {
		node := createServiceNode(resource)
		serviceMap.Nodes[node.ARN] = node
	}
	fmt.Printf("✓ %d nœuds créés\n\n", len(serviceMap.Nodes))

	// 3. Analyser les connexions
	fmt.Println("Étape 3: Analyse des connexions entre services...")
	analyzeConnections(ctx, cfg, serviceMap)
	fmt.Printf("✓ %d connexions détectées\n\n", len(serviceMap.Connections))

	// 4. Afficher la carte
	displayServiceMap(serviceMap)

	// 5. Exporter en JSON
	exportToJSON(serviceMap, "service_map.json")
	fmt.Println("\n✓ Carte exportée dans service_map.json")

	// 6. Générer un fichier DOT pour Graphviz
	exportToDOT(serviceMap, "service_map.dot")
	fmt.Println("✓ Graphe exporté dans service_map.dot (utilisez: dot -Tpng service_map.dot -o service_map.png)")
}

func getAllResources(ctx context.Context, cfg aws.Config) []types.ResourceTagMapping {
	client := resourcegroupstaggingapi.NewFromConfig(cfg)
	var allResources []types.ResourceTagMapping
	var paginationToken *string

	for {
		input := &resourcegroupstaggingapi.GetResourcesInput{
			PaginationToken:  paginationToken,
			ResourcesPerPage: int32Ptr(100),
		}

		result, err := client.GetResources(ctx, input)
		if err != nil {
			log.Printf("Erreur lors de la récupération des ressources: %v", err)
			break
		}

		allResources = append(allResources, result.ResourceTagMappingList...)

		if result.PaginationToken == nil {
			break
		}
		paginationToken = result.PaginationToken
	}

	return allResources
}

func createServiceNode(resource types.ResourceTagMapping) *ServiceNode {
	arn := *resource.ResourceARN
	parts := strings.Split(arn, ":")
	serviceType := ""
	if len(parts) >= 3 {
		serviceType = parts[2]
	}

	tags := make(map[string]string)
	name := arn
	for _, tag := range resource.Tags {
		tags[*tag.Key] = *tag.Value
		if *tag.Key == "Name" {
			name = *tag.Value
		}
	}

	return &ServiceNode{
		ARN:         arn,
		Name:        name,
		ServiceType: serviceType,
		Tags:        tags,
		Connections: []string{},
	}
}

func analyzeConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	// Analyser les connexions EC2
	analyzeEC2Connections(ctx, cfg, serviceMap)

	// Analyser les connexions Lambda
	analyzeLambdaConnections(ctx, cfg, serviceMap)

	// Analyser les connexions ELB
	analyzeELBConnections(ctx, cfg, serviceMap)

	// Analyser les connexions RDS
	analyzeRDSConnections(ctx, cfg, serviceMap)

	// Analyser les connexions S3
	analyzeS3Connections(ctx, cfg, serviceMap)

	// Analyser les connexions DynamoDB
	analyzeDynamoDBConnections(ctx, cfg, serviceMap)

	// Analyser les connexions SNS
	analyzeSNSConnections(ctx, cfg, serviceMap)

	// Analyser les connexions SQS
	analyzeSQSConnections(ctx, cfg, serviceMap)

	// Analyser les connexions API Gateway
	analyzeAPIGatewayConnections(ctx, cfg, serviceMap)

	// Analyser les connexions ECS
	analyzeECSConnections(ctx, cfg, serviceMap)

	// Analyser les connexions EventBridge
	analyzeEventBridgeConnections(ctx, cfg, serviceMap)
}

func analyzeEC2Connections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	ec2Client := ec2.NewFromConfig(cfg)
	
	// Récupérer les instances EC2
	instances, err := ec2Client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des instances EC2: %v", err)
		return
	}

	for _, reservation := range instances.Reservations {
		for _, instance := range reservation.Instances {
			instanceARN := fmt.Sprintf("arn:aws:ec2:%s::instance/%s", cfg.Region, *instance.InstanceId)
			
			// Connexion avec les Security Groups
			for _, sg := range instance.SecurityGroups {
				sgARN := fmt.Sprintf("arn:aws:ec2:%s::security-group/%s", cfg.Region, *sg.GroupId)
				addConnection(serviceMap, instanceARN, sgARN, "uses_security_group")
			}
			
			// Connexion avec les volumes EBS
			for _, mapping := range instance.BlockDeviceMappings {
				if mapping.Ebs != nil && mapping.Ebs.VolumeId != nil {
					volumeARN := fmt.Sprintf("arn:aws:ec2:%s::volume/%s", cfg.Region, *mapping.Ebs.VolumeId)
					addConnection(serviceMap, instanceARN, volumeARN, "attached_volume")
				}
			}
			
			// Connexion avec le VPC/Subnet
			if instance.VpcId != nil {
				vpcARN := fmt.Sprintf("arn:aws:ec2:%s::vpc/%s", cfg.Region, *instance.VpcId)
				addConnection(serviceMap, instanceARN, vpcARN, "in_vpc")
			}
		}
	}
}

func analyzeLambdaConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	lambdaClient := lambda.NewFromConfig(cfg)
	
	// Récupérer les fonctions Lambda
	functions, err := lambdaClient.ListFunctions(ctx, &lambda.ListFunctionsInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des fonctions Lambda: %v", err)
		return
	}

	for _, function := range functions.Functions {
		functionARN := *function.FunctionArn
		
		// Connexion avec le VPC si configuré
		if function.VpcConfig != nil && function.VpcConfig.VpcId != nil {
			vpcARN := fmt.Sprintf("arn:aws:ec2:%s::vpc/%s", cfg.Region, *function.VpcConfig.VpcId)
			addConnection(serviceMap, functionARN, vpcARN, "in_vpc")
		}
		
		// Analyser les event source mappings
		mappings, err := lambdaClient.ListEventSourceMappings(ctx, &lambda.ListEventSourceMappingsInput{
			FunctionName: function.FunctionName,
		})
		if err == nil {
			for _, mapping := range mappings.EventSourceMappings {
				if mapping.EventSourceArn != nil {
					addConnection(serviceMap, *mapping.EventSourceArn, functionARN, "triggers")
				}
			}
		}
	}
}

func analyzeELBConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	elbClient := elbv2.NewFromConfig(cfg)
	
	// Récupérer les load balancers
	lbs, err := elbClient.DescribeLoadBalancers(ctx, &elbv2.DescribeLoadBalancersInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des load balancers: %v", err)
		return
	}

	for _, lb := range lbs.LoadBalancers {
		lbARN := *lb.LoadBalancerArn
		
		// Connexion avec le VPC
		if lb.VpcId != nil {
			vpcARN := fmt.Sprintf("arn:aws:ec2:%s::vpc/%s", cfg.Region, *lb.VpcId)
			addConnection(serviceMap, lbARN, vpcARN, "in_vpc")
		}
		
		// Récupérer les target groups
		targetGroups, err := elbClient.DescribeTargetGroups(ctx, &elbv2.DescribeTargetGroupsInput{
			LoadBalancerArn: lb.LoadBalancerArn,
		})
		if err == nil {
			for _, tg := range targetGroups.TargetGroups {
				// Récupérer les targets (instances EC2, Lambda, etc.)
				targets, err := elbClient.DescribeTargetHealth(ctx, &elbv2.DescribeTargetHealthInput{
					TargetGroupArn: tg.TargetGroupArn,
				})
				if err == nil {
					for _, target := range targets.TargetHealthDescriptions {
						if target.Target != nil && target.Target.Id != nil {
							targetARN := fmt.Sprintf("arn:aws:ec2:%s::instance/%s", cfg.Region, *target.Target.Id)
							addConnection(serviceMap, lbARN, targetARN, "routes_to")
						}
					}
				}
			}
		}
	}
}

func analyzeRDSConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	rdsClient := rds.NewFromConfig(cfg)
	
	// Récupérer les instances RDS
	instances, err := rdsClient.DescribeDBInstances(ctx, &rds.DescribeDBInstancesInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des instances RDS: %v", err)
		return
	}

	for _, instance := range instances.DBInstances {
		instanceARN := *instance.DBInstanceArn
		
		// Connexion avec les Security Groups
		for _, sg := range instance.VpcSecurityGroups {
			sgARN := fmt.Sprintf("arn:aws:ec2:%s::security-group/%s", cfg.Region, *sg.VpcSecurityGroupId)
			addConnection(serviceMap, instanceARN, sgARN, "uses_security_group")
		}
		
		// Connexion avec les subnets
		if instance.DBSubnetGroup != nil && instance.DBSubnetGroup.VpcId != nil {
			vpcARN := fmt.Sprintf("arn:aws:ec2:%s::vpc/%s", cfg.Region, *instance.DBSubnetGroup.VpcId)
			addConnection(serviceMap, instanceARN, vpcARN, "in_vpc")
		}
	}
}

func analyzeS3Connections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	s3Client := s3.NewFromConfig(cfg)

	// Récupérer les buckets S3
	buckets, err := s3Client.ListBuckets(ctx, &s3.ListBucketsInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des buckets S3: %v", err)
		return
	}

	for _, bucket := range buckets.Buckets {
		bucketARN := fmt.Sprintf("arn:aws:s3:::%s", *bucket.Name)

		// Récupérer les notifications d'événements (connexions vers Lambda, SNS, SQS)
		notifications, err := s3Client.GetBucketNotificationConfiguration(ctx, &s3.GetBucketNotificationConfigurationInput{
			Bucket: bucket.Name,
		})
		if err == nil {
			// Connexions vers Lambda
			for _, lambdaConfig := range notifications.LambdaFunctionConfigurations {
				if lambdaConfig.LambdaFunctionArn != nil {
					addConnection(serviceMap, bucketARN, *lambdaConfig.LambdaFunctionArn, "triggers_lambda")
				}
			}

			// Connexions vers SNS
			for _, topicConfig := range notifications.TopicConfigurations {
				if topicConfig.TopicArn != nil {
					addConnection(serviceMap, bucketARN, *topicConfig.TopicArn, "publishes_to_sns")
				}
			}

			// Connexions vers SQS
			for _, queueConfig := range notifications.QueueConfigurations {
				if queueConfig.QueueArn != nil {
					addConnection(serviceMap, bucketARN, *queueConfig.QueueArn, "sends_to_sqs")
				}
			}
		}
	}
}

func analyzeDynamoDBConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	dynamoClient := dynamodb.NewFromConfig(cfg)

	// Récupérer les tables DynamoDB
	tables, err := dynamoClient.ListTables(ctx, &dynamodb.ListTablesInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des tables DynamoDB: %v", err)
		return
	}

	for _, tableName := range tables.TableNames {
		// Récupérer les détails de la table
		tableDesc, err := dynamoClient.DescribeTable(ctx, &dynamodb.DescribeTableInput{
			TableName: &tableName,
		})
		if err != nil {
			continue
		}

		if tableDesc.Table != nil && tableDesc.Table.TableArn != nil {
			// Récupérer les streams (connexions vers Lambda)
			if tableDesc.Table.LatestStreamArn != nil {
				// Chercher les Lambda qui consomment ce stream
				// Note: Cela nécessite de vérifier les event source mappings dans Lambda
				// Nous le ferons dans analyzeLambdaConnections de manière plus complète
			}
		}
	}
}

func analyzeSNSConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	snsClient := sns.NewFromConfig(cfg)

	// Récupérer les topics SNS
	topics, err := snsClient.ListTopics(ctx, &sns.ListTopicsInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des topics SNS: %v", err)
		return
	}

	for _, topic := range topics.Topics {
		if topic.TopicArn == nil {
			continue
		}
		topicARN := *topic.TopicArn

		// Récupérer les subscriptions du topic
		subscriptions, err := snsClient.ListSubscriptionsByTopic(ctx, &sns.ListSubscriptionsByTopicInput{
			TopicArn: topic.TopicArn,
		})
		if err != nil {
			continue
		}

		for _, sub := range subscriptions.Subscriptions {
			if sub.Endpoint == nil || sub.Protocol == nil {
				continue
			}

			protocol := *sub.Protocol
			endpoint := *sub.Endpoint

			// Créer la connexion en fonction du protocole
			switch protocol {
			case "lambda":
				addConnection(serviceMap, topicARN, endpoint, "invokes_lambda")
			case "sqs":
				addConnection(serviceMap, topicARN, endpoint, "sends_to_sqs")
			case "email", "email-json", "sms", "http", "https":
				// Ces endpoints ne sont pas des ressources AWS trackables
				continue
			}
		}
	}
}

func analyzeSQSConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	sqsClient := sqs.NewFromConfig(cfg)

	// Récupérer les queues SQS
	queues, err := sqsClient.ListQueues(ctx, &sqs.ListQueuesInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des queues SQS: %v", err)
		return
	}

	for _, queueURL := range queues.QueueUrls {
		// Récupérer les attributs de la queue
		attrs, err := sqsClient.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
			QueueUrl: &queueURL,
			AttributeNames: []sqstypes.QueueAttributeName{
				sqstypes.QueueAttributeNameQueueArn,
				sqstypes.QueueAttributeNameRedrivePolicy,
			},
		})
		if err != nil {
			continue
		}

		// Vérifier s'il y a une dead-letter queue
		if redrivePolicy, ok := attrs.Attributes["RedrivePolicy"]; ok && redrivePolicy != "" {
			// Le RedrivePolicy contient le deadLetterTargetArn
			// Format: {"deadLetterTargetArn":"arn:...","maxReceiveCount":"..."}
			// On pourrait parser le JSON pour extraire l'ARN de la DLQ
			_ = redrivePolicy
		}

		// Note: Les connexions SQS -> Lambda sont gérées via event source mappings dans Lambda
	}
}

func analyzeAPIGatewayConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	// API Gateway REST API (v1)
	apigwClient := apigateway.NewFromConfig(cfg)
	restAPIs, err := apigwClient.GetRestApis(ctx, &apigateway.GetRestApisInput{})
	if err == nil {
		for _, api := range restAPIs.Items {
			if api.Id == nil {
				continue
			}
			apiARN := fmt.Sprintf("arn:aws:apigateway:%s::/restapis/%s", cfg.Region, *api.Id)

			// Récupérer les ressources et méthodes
			resources, err := apigwClient.GetResources(ctx, &apigateway.GetResourcesInput{
				RestApiId: api.Id,
			})
			if err != nil {
				continue
			}

			for _, resource := range resources.Items {
				if resource.ResourceMethods == nil {
					continue
				}

				for methodType := range resource.ResourceMethods {
					// Récupérer l'intégration
					integration, err := apigwClient.GetIntegration(ctx, &apigateway.GetIntegrationInput{
						RestApiId:  api.Id,
						ResourceId: resource.Id,
						HttpMethod: &methodType,
					})
					if err != nil {
						continue
					}

					// Si l'intégration est vers Lambda
					if integration.Type == "AWS_PROXY" && integration.Uri != nil {
						uri := *integration.Uri
						// Format: arn:aws:apigateway:region:lambda:path/2015-03-31/functions/arn:aws:lambda:region:account-id:function:function-name/invocations
						if strings.Contains(uri, "lambda") {
							// Extraire l'ARN Lambda de l'URI
							parts := strings.Split(uri, "/functions/")
							if len(parts) >= 2 {
								lambdaARN := strings.Split(parts[1], "/invocations")[0]
								addConnection(serviceMap, apiARN, lambdaARN, "invokes_lambda")
							}
						}
					}
				}
			}
		}
	}

	// API Gateway HTTP API (v2)
	apigwv2Client := apigatewayv2.NewFromConfig(cfg)
	httpAPIs, err := apigwv2Client.GetApis(ctx, &apigatewayv2.GetApisInput{})
	if err == nil {
		for _, api := range httpAPIs.Items {
			apiARN := fmt.Sprintf("arn:aws:apigateway:%s::/apis/%s", cfg.Region, *api.ApiId)

			// Récupérer les intégrations
			integrations, err := apigwv2Client.GetIntegrations(ctx, &apigatewayv2.GetIntegrationsInput{
				ApiId: api.ApiId,
			})
			if err != nil {
				continue
			}

			for _, integration := range integrations.Items {
				if integration.IntegrationUri != nil && strings.Contains(*integration.IntegrationUri, "lambda") {
					// L'URI contient l'ARN Lambda directement
					lambdaARN := *integration.IntegrationUri
					addConnection(serviceMap, apiARN, lambdaARN, "invokes_lambda")
				}
			}
		}
	}
}

func analyzeECSConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	ecsClient := ecs.NewFromConfig(cfg)

	// Récupérer les clusters ECS
	clusters, err := ecsClient.ListClusters(ctx, &ecs.ListClustersInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des clusters ECS: %v", err)
		return
	}

	for _, clusterARN := range clusters.ClusterArns {
		// Récupérer les services du cluster
		services, err := ecsClient.ListServices(ctx, &ecs.ListServicesInput{
			Cluster: &clusterARN,
		})
		if err != nil {
			continue
		}

		for _, serviceARN := range services.ServiceArns {
			// Récupérer les détails du service
			serviceDetails, err := ecsClient.DescribeServices(ctx, &ecs.DescribeServicesInput{
				Cluster:  &clusterARN,
				Services: []string{serviceARN},
			})
			if err != nil || len(serviceDetails.Services) == 0 {
				continue
			}

			service := serviceDetails.Services[0]

			// Connexion avec le cluster
			addConnection(serviceMap, serviceARN, clusterARN, "runs_in_cluster")

			// Connexion avec les load balancers
			for _, lb := range service.LoadBalancers {
				if lb.TargetGroupArn != nil {
					// Connexion via target group
					addConnection(serviceMap, *lb.TargetGroupArn, serviceARN, "routes_to_ecs")
				}
			}

			// Connexion avec le VPC (via network configuration)
			if service.NetworkConfiguration != nil && service.NetworkConfiguration.AwsvpcConfiguration != nil {
				for _, subnetId := range service.NetworkConfiguration.AwsvpcConfiguration.Subnets {
					subnetARN := fmt.Sprintf("arn:aws:ec2:%s::subnet/%s", cfg.Region, subnetId)
					addConnection(serviceMap, serviceARN, subnetARN, "in_subnet")
				}

				for _, sgId := range service.NetworkConfiguration.AwsvpcConfiguration.SecurityGroups {
					sgARN := fmt.Sprintf("arn:aws:ec2:%s::security-group/%s", cfg.Region, sgId)
					addConnection(serviceMap, serviceARN, sgARN, "uses_security_group")
				}
			}
		}
	}
}

func analyzeEventBridgeConnections(ctx context.Context, cfg aws.Config, serviceMap *ServiceMap) {
	eventBridgeClient := eventbridge.NewFromConfig(cfg)

	// Récupérer les event buses
	eventBuses, err := eventBridgeClient.ListEventBuses(ctx, &eventbridge.ListEventBusesInput{})
	if err != nil {
		log.Printf("Erreur lors de la récupération des event buses: %v", err)
		return
	}

	for _, bus := range eventBuses.EventBuses {
		if bus.Arn == nil {
			continue
		}
		busARN := *bus.Arn

		// Récupérer les règles de cet event bus
		rules, err := eventBridgeClient.ListRules(ctx, &eventbridge.ListRulesInput{
			EventBusName: bus.Name,
		})
		if err != nil {
			continue
		}

		for _, rule := range rules.Rules {
			if rule.Arn == nil {
				continue
			}
			ruleARN := *rule.Arn

			// Connexion bus -> rule
			addConnection(serviceMap, busARN, ruleARN, "contains_rule")

			// Récupérer les targets de la règle
			targets, err := eventBridgeClient.ListTargetsByRule(ctx, &eventbridge.ListTargetsByRuleInput{
				Rule:         rule.Name,
				EventBusName: bus.Name,
			})
			if err != nil {
				continue
			}

			for _, target := range targets.Targets {
				if target.Arn == nil {
					continue
				}
				targetARN := *target.Arn

				// Connexion rule -> target
				if strings.Contains(targetARN, ":lambda:") {
					addConnection(serviceMap, ruleARN, targetARN, "invokes_lambda")
				} else if strings.Contains(targetARN, ":sns:") {
					addConnection(serviceMap, ruleARN, targetARN, "publishes_to_sns")
				} else if strings.Contains(targetARN, ":sqs:") {
					addConnection(serviceMap, ruleARN, targetARN, "sends_to_sqs")
				} else if strings.Contains(targetARN, ":states:") {
					addConnection(serviceMap, ruleARN, targetARN, "triggers_stepfunction")
				} else {
					addConnection(serviceMap, ruleARN, targetARN, "triggers")
				}
			}
		}
	}
}

func addConnection(serviceMap *ServiceMap, source, target, relationType string) {
	// Vérifier si les deux nœuds existent
	sourceNode, sourceExists := serviceMap.Nodes[source]
	_, targetExists := serviceMap.Nodes[target]
	
	if !sourceExists || !targetExists {
		return
	}
	
	// Éviter les doublons
	for _, conn := range serviceMap.Connections {
		if conn.Source == source && conn.Target == target {
			return
		}
	}
	
	serviceMap.Connections = append(serviceMap.Connections, Connection{
		Source:       source,
		Target:       target,
		RelationType: relationType,
	})
	
	sourceNode.Connections = append(sourceNode.Connections, target)
}

func displayServiceMap(serviceMap *ServiceMap) {
	fmt.Println("=== Carte des Services AWS ===\n")
	
	// Grouper par type de service
	serviceGroups := make(map[string][]*ServiceNode)
	for _, node := range serviceMap.Nodes {
		serviceGroups[node.ServiceType] = append(serviceGroups[node.ServiceType], node)
	}
	
	fmt.Printf("Services détectés:\n")
	for serviceType, nodes := range serviceGroups {
		fmt.Printf("  • %s: %d ressource(s)\n", serviceType, len(nodes))
	}
	
	fmt.Printf("\nConnexions:\n")
	connectionTypes := make(map[string]int)
	for _, conn := range serviceMap.Connections {
		connectionTypes[conn.RelationType]++
	}
	
	for relationType, count := range connectionTypes {
		fmt.Printf("  • %s: %d connexion(s)\n", relationType, count)
	}
	
	fmt.Printf("\nServices les plus connectés:\n")
	type nodeWithCount struct {
		node  *ServiceNode
		count int
	}
	var sortedNodes []nodeWithCount
	for _, node := range serviceMap.Nodes {
		if len(node.Connections) > 0 {
			sortedNodes = append(sortedNodes, nodeWithCount{node, len(node.Connections)})
		}
	}
	
	// Afficher les top 10
	limit := 10
	if len(sortedNodes) < limit {
		limit = len(sortedNodes)
	}
	for i := 0; i < limit; i++ {
		maxIdx := i
		for j := i + 1; j < len(sortedNodes); j++ {
			if sortedNodes[j].count > sortedNodes[maxIdx].count {
				maxIdx = j
			}
		}
		sortedNodes[i], sortedNodes[maxIdx] = sortedNodes[maxIdx], sortedNodes[i]
		fmt.Printf("  %d. %s (%s): %d connexion(s)\n", 
			i+1, sortedNodes[i].node.Name, sortedNodes[i].node.ServiceType, sortedNodes[i].count)
	}
}

func exportToJSON(serviceMap *ServiceMap, filename string) {
	data, err := json.MarshalIndent(serviceMap, "", "  ")
	if err != nil {
		log.Printf("Erreur lors de l'export JSON: %v", err)
		return
	}
	
	err = os.WriteFile(filename, data, 0644)
	if err != nil {
		log.Printf("Erreur lors de l'écriture du fichier JSON: %v", err)
	}
}

func exportToDOT(serviceMap *ServiceMap, filename string) {
	f, err := os.Create(filename)
	if err != nil {
		log.Printf("Erreur lors de la création du fichier DOT: %v", err)
		return
	}
	defer f.Close()
	
	f.WriteString("digraph AWS_Services {\n")
	f.WriteString("  rankdir=LR;\n")
	f.WriteString("  node [shape=box, style=rounded];\n\n")
	
	// Définir les couleurs par type de service
	serviceColors := map[string]string{
		"ec2":                      "#FF9900",
		"s3":                       "#569A31",
		"rds":                      "#527FFF",
		"lambda":                   "#FF9900",
		"ecs":                      "#FF9900",
		"elasticloadbalancing":     "#8C4FFF",
		"dynamodb":                 "#4053D6",
	}
	
	// Créer un ID court pour chaque nœud
	nodeIDs := make(map[string]string)
	idCounter := 0
	for arn := range serviceMap.Nodes {
		nodeIDs[arn] = fmt.Sprintf("node%d", idCounter)
		idCounter++
	}
	
	// Écrire les nœuds
	for arn, node := range serviceMap.Nodes {
		color := serviceColors[node.ServiceType]
		if color == "" {
			color = "#666666"
		}
		label := strings.ReplaceAll(node.Name, "\"", "\\\"")
		if len(label) > 40 {
			label = label[:37] + "..."
		}
		f.WriteString(fmt.Sprintf("  %s [label=\"%s\\n(%s)\", fillcolor=\"%s\", style=\"filled,rounded\"];\n", 
			nodeIDs[arn], label, node.ServiceType, color))
	}
	
	f.WriteString("\n")
	
	// Écrire les connexions
	for _, conn := range serviceMap.Connections {
		sourceID := nodeIDs[conn.Source]
		targetID := nodeIDs[conn.Target]
		f.WriteString(fmt.Sprintf("  %s -> %s [label=\"%s\"];\n", 
			sourceID, targetID, conn.RelationType))
	}
	
	f.WriteString("}\n")
}

func int32Ptr(v int32) *int32 {
	return &v
}