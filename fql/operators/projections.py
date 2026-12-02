#
#    This is funqDB, a query processing library and system built around FDM and FQL.
#
#    Copyright (C) 2026 Prof. Dr. Jens Dittrich, Saarland University
#
#    This program is free software: you can redistribute it and/or modify
#    it under the terms of the GNU Affero General Public License as
#    published by the Free Software Foundation, either version 3 of the
#    License, or (at your option) any later version.
#
#    This program is distributed in the hope that it will be useful,
#    but WITHOUT ANY WARRANTY; without even the implied warranty of
#    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#    GNU Affero General Public License for more details.
#
#    You should have received a copy of the GNU Affero General Public License
#    along with this program.  If not, see <https://www.gnu.org/licenses/>.
#
#

from typing import Any, Mapping

from fdm.attribute_functions import projection_sources
from fql.operators.APIs import OperatorInput
from fql.operators.transforms import transform


class project[INPUT_AttributeFunction, OUTPUT_AttributeFunction](
    transform[INPUT_AttributeFunction, OUTPUT_AttributeFunction]
):
    """A projection operator. Implemented as a transform operator that deletes all items from the input function that
    are not in the given set of attributes. Note that if you project to an attribute that does not exist in the input
    function, the output function will simply not contain that attribute, instead of throwing an error. This is because
    in FDM and FQL, missing attributes are simply not present in the attribute function, rather than being present with
    a null value. A keyword sets the name a value is stored under: ``project(rf, dept="department.name")``.
    """

    def __init__(
        self,
        input_function: OperatorInput[INPUT_AttributeFunction],
        /,  # a keyword may be named "input_function"
        *attributes: Any,
        **aliases: Any,
    ):
        """Initialize the project operator with the given set of attributes to project to.
        @param input_function: The input attribute function to project.
        @param attributes: The set of attributes to project to.
        @param aliases: name=attribute pairs; the value found at the attribute (or path) is
            stored under the name.
        @raises ValueError: As raised by ``projection_sources``: no attribute, an alias name with ``.``
            or ``__``, or two different attributes stored under the same name.
        """
        # the names need no data: a projection that can never run fails here, not on .result
        projection_sources(attributes, aliases)
        super().__init__(
            input_function,
            # redirect the transformation function to the projection function:
            transformation_function=lambda af: af.project(*attributes, **aliases),
        )
        self.attributes: tuple[Any, ...] = attributes
        self.aliases: dict[str, Any] = aliases

    def _plan_params(self) -> Mapping[str, Any]:
        """Hide the internal projection lambda; ``attributes`` reaches the plan
        via the default public-attribute scan. ``aliases`` is given as ``[name, key]``
        pairs (a key may be a path); a projection without keywords has no ``aliases``
        entry in its plan.

        @return: the parameters of this projection for its plan node.
        """
        params: dict[str, Any] = dict(super()._plan_params())
        del params["transformation_function"]
        del params["aliases"]
        # pairs, not a dict: reading a plan back takes a dict with a "type" key for a tagged value
        if self.aliases:
            params["aliases"] = [[name, key] for name, key in self.aliases.items()]
        return params
