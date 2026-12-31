import { defineRule, type ESTree } from "@oxlint/plugins";

const FORKS = ["runFork", "forkDetach"];
const WRAPPERS = ["YieldExpression", "AwaitExpression", "UnaryExpression"];

/** Keep forked Effect work owned: an unscoped fork whose fiber is discarded starts work that nothing joins or interrupts. */
export const noUnownedForkRule = defineRule({
	meta: {
		type: "problem",
		docs: { description: "Disallow discarding the fiber returned by an Effect fork." },
		messages: {
			unownedFork:
				'"Effect.{{fork}}" starts a fiber nothing owns. Keep the fiber and join or interrupt it, or run the work in the scope that owns its lifetime.',
		},
	},
	create(context) {
		return {
			CallExpression(node) {
				const callee = node.callee;
				if (
					callee.type !== "MemberExpression" ||
					callee.object.type !== "Identifier" ||
					callee.object.name !== "Effect" ||
					callee.property.type !== "Identifier" ||
					!FORKS.includes(callee.property.name)
				)
					return;
				let value: ESTree.Node = node;
				while (WRAPPERS.includes(value.parent.type)) value = value.parent;
				if (value.parent.type === "ExpressionStatement")
					context.report({ node, messageId: "unownedFork", data: { fork: callee.property.name } });
			},
		};
	},
});
